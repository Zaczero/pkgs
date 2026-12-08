# Python suspension or dispatch during Arrow foreign-buffer capture

Borrowing a foreign Arrow C Data Interface shell or `ForeignArrowBuffer` relies
on producer quiescence: neither another Python thread nor a nested provider
callback may mutate, reallocate, or release the producer's buffers while bytes
are being snapshotted into owned Rust storage.

## Recommendation

Keep Arrow capture helpers strictly native and synchronous until every foreign
buffer has been copied into owned memory and the `MovedArrowShell` has been
dropped. Move any `Python::detach` or Python object method calls outside the
capture window.
