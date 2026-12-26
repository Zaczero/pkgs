use super::*;

fn data_row(fields: &[Option<&[u8]>]) -> Vec<u8> {
    let mut row = u16::try_from(fields.len()).unwrap().to_be_bytes().to_vec();
    for field in fields {
        let size = field.map_or(-1, |bytes| i32::try_from(bytes.len()).unwrap());
        row.extend_from_slice(&size.to_be_bytes());
        if let Some(bytes) = field {
            row.extend_from_slice(bytes);
        }
    }
    row
}

async fn wire(bytes: &[u8], limit: Option<u32>) -> Wire {
    let (client, mut server) = tokio::io::duplex(bytes.len());
    server.write_all(bytes).await.unwrap();
    let socket: Box<dyn Transport> = Box::new(client);
    Wire {
        socket: BufStream::with_capacity(32, 32, socket),
        row_scratch: Vec::new(),
        max_value_bytes: limit,
        observation: None,
    }
}

#[tokio::test]
async fn header_consumes_only_its_bytes_when_read_buffer_splits_it() {
    // The 32-byte read buffer ends three bytes into the second header.
    let bytes = [
        packet(Some(b'D'), &[&[b'x'; 24]]).unwrap(),
        packet(Some(b'C'), &[b"SELECT 1\0"]).unwrap(),
        packet(Some(b'Z'), &[b"I"]).unwrap(),
    ]
    .concat();
    let mut wire = wire(&bytes, None).await;
    assert_eq!(wire.header().await.unwrap(), (b'D', 24));
    wire.skip(24).await.unwrap();
    assert_eq!(wire.header().await.unwrap(), (b'C', 9));
    assert_eq!(wire.read_command_tag(9).await.unwrap(), "SELECT 1");
    assert_eq!(wire.header().await.unwrap(), (b'Z', 1));
    assert_eq!(wire.read_status(1).await.unwrap(), b'I');
}

#[tokio::test]
async fn fragmented_row_staging_reuses_and_releases_capacity() {
    let row = data_row(&[None, Some(&[b'x'; 200])]);
    let huge = data_row(&[Some(&vec![b'y'; 70 * 1024])]);
    let mut wire = wire(&[&row[..], &huge, &row, b"I"].concat(), None).await;
    let len = row.len() as u64;
    let first = wire
        .decode_row(len, |buf| {
            assert_eq!(buf, row);
            Ok(buf.as_ptr().addr())
        })
        .await
        .unwrap();
    assert_eq!(wire.row_scratch.as_ptr().addr(), first);
    wire.decode_row(huge.len() as u64, |buf| {
        assert_eq!(buf, huge);
        Ok(())
    })
    .await
    .unwrap();
    let last = wire
        .decode_row(len, |buf| {
            assert_eq!(buf, row);
            Ok(buf.as_ptr().addr())
        })
        .await
        .unwrap();
    assert_eq!(first, last);
    assert_eq!(wire.read_status(1).await.unwrap(), b'I');
    assert_eq!(wire.row_scratch.capacity(), 0);
}

#[tokio::test]
async fn oversize_field_keeps_following_frame_aligned() {
    for oversize in [
        data_row(&[None, Some(b"four")]),
        data_row(&[None, Some(&[b'w'; 48])]),
    ] {
        for discard in [false, true] {
            let mut wire = wire(&[&oversize[..], b"I"].concat(), Some(3)).await;
            let length = oversize.len() as u64;
            let result = if discard {
                wire.discard_row(length).await
            } else {
                wire.decode_row(length, |_| panic!("rejected row reached the decoder"))
                    .await
            };
            assert!(matches!(
                result,
                Err(Failure::ColumnDecoding { index: 1, .. })
            ));
            assert_eq!(wire.row_scratch.capacity(), 0);
            assert_eq!(wire.read_status(1).await.unwrap(), b'I');
        }
    }
}

#[test]
fn parse_server_version_handles_release_and_prerelease_formats() {
    assert_eq!(
        parse_server_version("18.7 (Debian 18.7-1.pgdg120+1)"),
        Some(vec![18, 7])
    );
    assert_eq!(parse_server_version("18.0"), Some(vec![18, 0]));
    assert_eq!(parse_server_version("19beta1"), Some(vec![19]));
    assert_eq!(parse_server_version("14.12"), Some(vec![14, 12]));
    assert_eq!(parse_server_version("9.6.24"), Some(vec![9, 6, 24]));
    assert_eq!(parse_server_version("17rc1"), Some(vec![17]));
    assert_eq!(parse_server_version("17.0devel"), Some(vec![17, 0]));
    assert_eq!(parse_server_version("18."), Some(vec![18]));
    assert_eq!(parse_server_version(""), None);
    assert_eq!(parse_server_version("beta1"), None);
    assert_eq!(parse_server_version(".18"), None);
    assert_eq!(parse_server_version("99999999999999999999.1"), None);
}

#[tokio::test]
async fn parameter_status_records_and_updates_values() {
    let obs = Arc::new(Observation::new(false));
    let bytes = [
        packet(Some(b'S'), &[b"server_version\0", b"18.7 (Debian)\0"]).unwrap(),
        packet(Some(b'S'), &[b"TimeZone\0", b"UTC\0"]).unwrap(),
        packet(Some(b'S'), &[b"TimeZone\0", b"Europe/Warsaw\0"]).unwrap(),
        packet(Some(b'Z'), &[b"I"]).unwrap(),
    ]
    .concat();
    let (client, mut server) = tokio::io::duplex(bytes.len());
    server.write_all(&bytes).await.unwrap();
    let mut wire = Wire::new(Box::new(client), Some(Arc::clone(&obs)));
    assert_eq!(wire.header().await.unwrap(), (b'Z', 1));
    assert_eq!(
        obs.parameter_status("server_version").as_deref(),
        Some("18.7 (Debian)")
    );
    assert_eq!(obs.server_version(), Some(vec![18, 7]));
    assert_eq!(obs.parameter_status("TimeZone").as_deref(), Some("Europe/Warsaw"));
    assert_eq!(obs.parameter_status("missing"), None);
}
