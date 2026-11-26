use std::fs::File;
use std::mem;
use std::sync::Arc;

use smallvec::SmallVec;
use tokio::sync::{AcquireError, Semaphore, TryAcquireError};

use crate::bridge::PayloadBytes;
use crate::config::{ResponseHeaderConfig, ServerConfig};
use crate::http::header::{
    ResponseConnectionDirective, ResponseHeaderScan, apply_default_response_headers_with_scan,
    inspect_response_headers, prepare_fixed_length_response_headers_with_scan,
    prepare_response_headers_without_content_length, prepare_streaming_response_headers_with_scan,
};
use crate::http::types::{
    EarlyHintLinks, FinalResponseStatus, HttpStatusCode, ResponseHeaders, ResponseTrailers,
};

/// Connection-wide outbound-body capacity. A body keeps this credit from ASGI
/// admission until its bytes leave the writer or its owning response is
/// dropped, so event-count queues cannot turn into an unbounded payload queue.
#[derive(Clone, Debug)]
pub(crate) struct ResponseByteBudget {
    permits: Arc<Semaphore>,
    capacity: u32,
}

impl ResponseByteBudget {
    pub(crate) fn new(capacity: u32) -> Self {
        assert!(
            capacity != 0,
            "outbound response byte budget must be non-zero"
        );
        Self {
            permits: Arc::new(Semaphore::new(capacity as usize)),
            capacity,
        }
    }

    fn charge(&self, len: usize) -> u32 {
        u32::try_from(len).unwrap_or(u32::MAX).min(self.capacity)
    }

    pub(crate) fn try_acquire(
        &self,
        len: usize,
    ) -> Result<Option<ResponseBytePermit>, TryAcquireError> {
        let charge = self.charge(len);
        if charge == 0 {
            return Ok(None);
        }
        // Borrowed, not owned: the permit is forgotten on the next line, so
        // an owned one only cloned the `Arc` in order to drop it again.
        self.permits.try_acquire_many(charge)?.forget();
        // `ResponseBytePermit` returns credit incrementally as DATA is
        // written, which an opaque semaphore permit cannot represent.
        Ok(Some(ResponseBytePermit::new(
            Arc::clone(&self.permits),
            charge,
            len,
        )))
    }

    pub(crate) async fn acquire(
        &self,
        len: usize,
    ) -> Result<Option<ResponseBytePermit>, AcquireError> {
        let charge = self.charge(len);
        if charge == 0 {
            return Ok(None);
        }
        self.permits.acquire_many(charge).await?.forget();
        Ok(Some(ResponseBytePermit::new(
            Arc::clone(&self.permits),
            charge,
            len,
        )))
    }

    #[cfg(test)]
    pub(crate) fn available(&self) -> usize {
        self.permits.available_permits()
    }
}

/// A body-owned portion of a [`ResponseByteBudget`]. Credit is returned as the
/// body reaches the wire; dropping it returns whatever is left.
#[derive(Debug)]
pub(crate) struct ResponseBytePermit {
    permits: Arc<Semaphore>,
    credit: RetainedCredit,
}

/// The unit in which this body can return its admission credit.
#[derive(Debug)]
enum RetainedCredit {
    /// One credit per unwritten byte, including zero after the final write.
    WrittenBytes { remaining: u32 },
    /// A clamped charge has no per-byte meaning and stays held until drop.
    WholeBody { charge: u32 },
}

impl ResponseBytePermit {
    fn new(permits: Arc<Semaphore>, charge: u32, len: usize) -> Self {
        Self {
            permits,
            credit: if usize::try_from(charge).is_ok_and(|charge| charge < len) {
                RetainedCredit::WholeBody { charge }
            } else {
                RetainedCredit::WrittenBytes { remaining: charge }
            },
        }
    }

    /// Return credit for body bytes that have reached the wire.
    ///
    /// A body at or under the connection capacity is charged its own length,
    /// so this is one credit per byte. An oversized body's charge is clamped
    /// to the capacity and therefore says nothing about its length: releasing
    /// it per byte handed the entire charge back after the first `capacity`
    /// bytes while the rest of the body was still queued, so admitting the
    /// next body cost only `capacity` bytes of drain while adding a whole body
    /// to the queue, and the queue grew without bound.
    ///
    /// Such a body instead holds its charge until the permit is dropped, which
    /// happens when the body is fully written or abandoned. That bounds what
    /// can be queued to one body plus the capacity, for a body of any size --
    /// deliberately with no arithmetic on the length, so a response measured in
    /// hundreds of gigabytes is bounded exactly like any other.
    pub(crate) fn release_written(&mut self, len: usize) {
        match &mut self.credit {
            RetainedCredit::WrittenBytes { remaining } => {
                let released = u32::try_from(len).unwrap_or(u32::MAX).min(*remaining);
                if released != 0 {
                    *remaining = remaining
                        .checked_sub(released)
                        .expect("released credit was bounded by retained charge");
                    self.permits.add_permits(released as usize);
                }
            },
            RetainedCredit::WholeBody { .. } => {},
        }
    }
}

impl Drop for ResponseBytePermit {
    fn drop(&mut self) {
        let credit = match self.credit {
            RetainedCredit::WrittenBytes { remaining } => remaining,
            RetainedCredit::WholeBody { charge } => charge,
        };
        if credit != 0 {
            self.permits.add_permits(credit as usize);
        }
    }
}

/// Response body bytes plus their optional H2 connection credit. HTTP/1 and
/// internal response construction use the same type with no credit.
#[derive(Debug)]
pub(crate) struct ResponseBody {
    data: PayloadBytes,
    credit: Option<ResponseBytePermit>,
}

impl ResponseBody {
    pub(crate) const fn new(data: PayloadBytes) -> Self {
        Self { data, credit: None }
    }

    pub(crate) const fn with_credit(
        data: PayloadBytes,
        credit: Option<ResponseBytePermit>,
    ) -> Self {
        Self { data, credit }
    }

    pub(crate) fn len(&self) -> usize {
        self.data.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    pub(crate) fn into_parts(self) -> (PayloadBytes, Option<ResponseBytePermit>) {
        (self.data, self.credit)
    }
}

impl AsRef<[u8]> for ResponseBody {
    fn as_ref(&self) -> &[u8] {
        self.data.as_ref()
    }
}

impl From<PayloadBytes> for ResponseBody {
    fn from(data: PayloadBytes) -> Self {
        Self::new(data)
    }
}

/// A byte range of an open file, ready to be written out.
///
/// `start` and `len` travel together because they are only meaningful as a
/// pair: every read is positional from `start`, so the handle's own position is
/// never consulted and never moved. That is what makes it safe to stream a
/// descriptor an application still owns and may keep using —
/// `http.response.zerocopysend` duplicates such a descriptor, and the duplicate
/// shares its position with the original.
///
/// A pathsend file this server opened itself simply starts at zero.
#[derive(Debug)]
pub(crate) struct FileSegment {
    pub(crate) file: File,
    pub(crate) start: u64,
    pub(crate) len: usize,
    /// Admission credit, held until the segment is written or dropped.
    ///
    /// A queued segment costs a descriptor, not just memory, and the HTTP/2
    /// writer's body queue is unbounded. Without this a flow-controlled client
    /// could have an application queue segments until the process runs out of
    /// descriptors, since the event channel's permits are released as soon as
    /// the writer takes the command.
    pub(crate) credit: Option<ResponseBytePermit>,
}

impl FileSegment {
    pub(crate) const fn new(
        file: File,
        start: u64,
        len: usize,
        credit: Option<ResponseBytePermit>,
    ) -> Self {
        Self {
            file,
            start,
            len,
            credit,
        }
    }
}

#[derive(Debug)]
pub(crate) enum FinalResponseBody {
    Empty,
    Bytes(ResponseBody),
    File(FileSegment),
    Suppressed { len: usize },
}

impl FinalResponseBody {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Bytes(body) => body.len(),
            Self::File(segment) => segment.len,
            Self::Suppressed { len } => *len,
        }
    }
}

#[derive(Debug)]
pub(crate) struct ResponseStart {
    status: FinalResponseStatus,
    headers: ResponseHeaders,
    scan: ResponseHeaderScan,
    directive: ResponseConnectionDirective,
}

impl ResponseStart {
    #[cfg(test)]
    pub(crate) fn new(status: HttpStatusCode, headers: ResponseHeaders) -> Self {
        Self::from_final(
            FinalResponseStatus::new(status)
                .expect("response actions cannot be constructed from informational statuses"),
            headers,
            ResponseConnectionDirective::default(),
        )
    }

    pub(crate) fn from_final(
        status: FinalResponseStatus,
        headers: ResponseHeaders,
        directive: ResponseConnectionDirective,
    ) -> Self {
        let scan = inspect_response_headers(&headers);
        Self {
            status,
            headers,
            scan,
            directive,
        }
    }

    pub(crate) const fn status(&self) -> HttpStatusCode {
        self.status.get()
    }

    pub(crate) const fn directive(&self) -> ResponseConnectionDirective {
        self.directive
    }

    pub(crate) const fn declared_content_length(&self) -> Option<usize> {
        self.scan.content_length()
    }

    pub(crate) fn apply_default_headers(&mut self, config: &ServerConfig) {
        if self.status().forbids_content_length() {
            prepare_response_headers_without_content_length(
                &mut self.headers,
                &mut self.scan,
                &config.response_headers,
            );
        } else {
            apply_default_response_headers_with_scan(&mut self.headers, &mut self.scan, config);
        }
    }

    pub(crate) fn prepare_known_length(&mut self, config: &ResponseHeaderConfig, len: usize) {
        if self.status().forbids_content_length() {
            prepare_response_headers_without_content_length(
                &mut self.headers,
                &mut self.scan,
                config,
            );
            return;
        }
        prepare_fixed_length_response_headers_with_scan(
            &mut self.headers,
            &mut self.scan,
            config,
            len,
        );
    }

    /// Settle the framing of an indeterminate-length response.
    ///
    /// `expects_trailers` carries an HTTP/1.1-only rule: RFC 9110 6.5.1 allows
    /// a trailer section only under a framing that supports one, and in
    /// HTTP/1.1 that is chunked. Honouring a declared length here would frame
    /// the body by length and leave the chunked terminator to be read as the
    /// start-line of the next response on a keep-alive connection. HTTP/2
    /// frames trailers itself and passes `false`.
    pub(crate) fn prepare_streaming(
        &mut self,
        config: &ResponseHeaderConfig,
        expects_trailers: bool,
    ) -> Option<usize> {
        if self.status().forbids_content_length() || expects_trailers {
            prepare_response_headers_without_content_length(
                &mut self.headers,
                &mut self.scan,
                config,
            );
            None
        } else {
            prepare_streaming_response_headers_with_scan(&mut self.headers, &mut self.scan, config)
        }
    }

    pub(crate) fn strip_http2_only_fields(&mut self) {
        if self.directive == ResponseConnectionDirective::Upgrade {
            self.directive = ResponseConnectionDirective::None;
            self.headers
                .retain(|(name, _)| name.as_bytes() != b"upgrade");
        }
    }

    pub(crate) fn take_for_action(&mut self) -> Self {
        Self {
            status: self.status,
            headers: mem::take(&mut self.headers),
            scan: self.scan,
            directive: self.directive,
        }
    }

    pub(crate) fn into_status_headers(self) -> (HttpStatusCode, ResponseHeaders) {
        (self.status(), self.headers)
    }
}

#[derive(Debug)]
pub(crate) enum ResponseAction {
    Final {
        start: ResponseStart,
        body: FinalResponseBody,
    },
    Start {
        start: ResponseStart,
        /// The response will end with a trailer section, which HTTP/1.1 can
        /// only frame as chunked.
        expects_trailers: bool,
    },
    Body(ResponseBody),
    File(FileSegment),
    Finish,
    FinishWithTrailers(ResponseTrailers),
    /// An interim 103 block. Deliberately carries no status and no
    /// `end_stream`: it cannot terminate a stream or become a final response.
    EarlyHint(EarlyHintLinks),
    InternalError,
    AbortIncomplete,
}

pub(crate) type ResponseActions = SmallVec<[ResponseAction; 2]>;

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::{ResponseAction, ResponseBody, ResponseByteBudget, ResponseStart};
    use crate::bridge::PayloadBytes;
    use crate::config::ResponseHeaderConfig;
    use crate::http;

    #[test]
    fn response_start_canonicalizes_duplicate_content_length_once() {
        let mut start = ResponseStart::new(http::types::status_code::OK, vec![
            (
                Bytes::from_static(b"content-length").into(),
                Bytes::from_static(b"1").into(),
            ),
            (
                Bytes::from_static(b"content-length").into(),
                Bytes::from_static(b"1").into(),
            ),
        ]);

        start.prepare_known_length(&ResponseHeaderConfig::default(), 7);
        let (_, headers) = start.into_status_headers();

        assert_eq!(
            http::header::inspect_response_headers(&headers).content_length(),
            Some(7)
        );
        assert_eq!(
            headers
                .iter()
                .filter(|(name, _)| name.as_bytes() == b"content-length")
                .count(),
            1,
        );
    }

    #[tokio::test]
    async fn an_oversized_body_holds_the_whole_budget_until_it_is_written() {
        // The charge is clamped to the capacity, so releasing it one-for-one
        // returned everything after the first `capacity` bytes and left the
        // rest of the body queued against a fully available budget -- the next
        // body was then admitted for `capacity` bytes of drain while adding a
        // whole body to the queue.
        let budget = ResponseByteBudget::new(64);
        let mut credit = budget
            .try_acquire(640)
            .expect("budget is open")
            .expect("non-empty body consumes credit");
        assert_eq!(budget.available(), 0);

        credit.release_written(64);
        assert_eq!(
            budget.available(),
            0,
            "an oversized body's charge says nothing about its length, so no \
             part of it can be earned back mid-body"
        );

        credit.release_written(576);
        assert_eq!(
            budget.available(),
            0,
            "still not while the body is in flight"
        );

        drop(credit);
        assert_eq!(
            budget.available(),
            64,
            "the charge returns when the body is written or abandoned"
        );
    }

    #[tokio::test]
    async fn an_enormous_body_is_bounded_like_any_other() {
        // Lengths past u32 must not be clamped into an early release: a
        // hundreds-of-gigabytes response is rare, not a special case.
        let budget = ResponseByteBudget::new(64);
        let mut credit = budget
            .try_acquire(300 * 1024 * 1024 * 1024)
            .expect("budget is open")
            .expect("non-empty body consumes credit");
        assert_eq!(budget.available(), 0);

        credit.release_written(64 * 1024 * 1024 * 1024);
        assert_eq!(
            budget.available(),
            0,
            "writing more bytes than the whole budget must not free it"
        );

        drop(credit);
        assert_eq!(budget.available(), 64);
    }

    #[tokio::test]
    async fn a_body_within_the_budget_still_releases_one_credit_per_byte() {
        let budget = ResponseByteBudget::new(64);
        let mut credit = budget
            .try_acquire(40)
            .expect("budget is open")
            .expect("non-empty body consumes credit");
        assert_eq!(budget.available(), 24);

        credit.release_written(10);
        assert_eq!(budget.available(), 34);
        credit.release_written(30);
        assert_eq!(budget.available(), 64);
    }

    #[tokio::test]
    async fn discarding_an_unapplied_response_action_releases_body_credit() {
        let budget = ResponseByteBudget::new(64);
        let credit = budget
            .acquire(64)
            .await
            .expect("budget is open")
            .expect("non-empty body consumes credit");
        let action = ResponseAction::Body(ResponseBody::with_credit(
            PayloadBytes::from(Bytes::from_static(b"body")),
            Some(credit),
        ));
        let next = tokio::spawn({
            let budget = budget.clone();
            async move { budget.acquire(64).await }
        });
        tokio::task::yield_now().await;
        assert!(
            !next.is_finished(),
            "an unapplied action must retain its body credit"
        );
        drop(action);
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(1), next)
                .await
                .expect("application failure releases a blocked producer")
                .expect("producer task joins")
                .expect("budget remains open")
                .is_some(),
            "application failure before transport lowering must not leak credit"
        );
    }

    #[test]
    fn response_start_adds_missing_content_length() {
        let mut start = ResponseStart::new(http::types::status_code::OK, vec![(
            Bytes::from_static(b"content-type").into(),
            Bytes::from_static(b"text/plain").into(),
        )]);

        start.prepare_known_length(&ResponseHeaderConfig::default(), 5);
        let (_, headers) = start.into_status_headers();

        assert_eq!(
            http::header::inspect_response_headers(&headers).content_length(),
            Some(5)
        );
    }

    #[test]
    fn response_start_removes_content_length_when_the_status_forbids_it() {
        let mut start = ResponseStart::new(http::types::status_code::NO_CONTENT, vec![(
            Bytes::from_static(b"content-length").into(),
            Bytes::from_static(b"7").into(),
        )]);

        start.prepare_known_length(&ResponseHeaderConfig::default(), 0);
        let (_, headers) = start.into_status_headers();

        assert!(
            headers
                .iter()
                .all(|(name, _)| name.kind() != http::types::ResponseHeaderKind::ContentLength)
        );
    }

    #[test]
    fn response_header_preparation_keeps_headers_and_scan_in_lockstep() {
        type ContentLengthCase = (&'static str, &'static [&'static [u8]], Option<usize>);

        fn headers(values: &[&[u8]]) -> http::types::ResponseHeaders {
            values
                .iter()
                .map(|value| {
                    (
                        Bytes::from_static(b"content-length").into(),
                        Bytes::copy_from_slice(value).into(),
                    )
                })
                .collect()
        }

        let cases: [ContentLengthCase; 4] = [
            ("missing", &[], None),
            ("valid", &[b"5"], Some(5)),
            ("invalid", &[b"bad"], None),
            ("conflicting", &[b"5", b"6"], None),
        ];
        for (name, values, declared) in cases {
            let mut known = ResponseStart::new(http::types::status_code::OK, headers(values));
            known.prepare_known_length(&ResponseHeaderConfig::default(), 7);
            assert_eq!(known.declared_content_length(), Some(7), "{name}");
            let (_, known_headers) = known.into_status_headers();
            assert_eq!(
                http::header::inspect_response_headers(&known_headers).content_length(),
                Some(7),
                "{name}",
            );

            let mut streaming = ResponseStart::new(http::types::status_code::OK, headers(values));
            assert_eq!(
                streaming.prepare_streaming(&ResponseHeaderConfig::default(), false),
                declared,
                "{name}",
            );
            assert_eq!(streaming.declared_content_length(), declared, "{name}");
            let (_, streaming_headers) = streaming.into_status_headers();
            assert_eq!(
                http::header::inspect_response_headers(&streaming_headers).content_length(),
                declared,
                "{name}",
            );
        }
    }

    #[rstest::rstest]
    #[case::disabled(false)]
    #[case::enabled(true)]
    fn no_content_clears_content_length_but_not_modified_preserves_representation_metadata(
        #[case] streaming: bool,
    ) {
        let headers = vec![(
            Bytes::from_static(b"content-length").into(),
            Bytes::from_static(b"7").into(),
        )];
        let mut no_content = ResponseStart::new(http::types::status_code::NO_CONTENT, headers);
        if streaming {
            assert_eq!(
                no_content.prepare_streaming(&ResponseHeaderConfig::default(), false),
                None
            );
        } else {
            no_content.prepare_known_length(&ResponseHeaderConfig::default(), 7);
        }
        assert_eq!(no_content.declared_content_length(), None);
        let (_, headers) = no_content.into_status_headers();
        assert!(
            headers
                .iter()
                .all(|(name, _)| { name.kind() != http::types::ResponseHeaderKind::ContentLength })
        );

        let headers = vec![(
            Bytes::from_static(b"content-length").into(),
            Bytes::from_static(b"7").into(),
        )];
        let mut not_modified = ResponseStart::new(http::types::status_code::NOT_MODIFIED, headers);
        if streaming {
            assert_eq!(
                not_modified.prepare_streaming(&ResponseHeaderConfig::default(), false),
                Some(7)
            );
        } else {
            not_modified.prepare_known_length(&ResponseHeaderConfig::default(), 7);
        }
        assert_eq!(not_modified.declared_content_length(), Some(7));
    }

    #[test]
    fn informational_status_cannot_construct_a_response_action_start() {
        let informational = http::types::HttpStatusCode::new(103).expect("valid HTTP status");
        assert!(http::types::FinalResponseStatus::new(informational).is_none());
    }
}
