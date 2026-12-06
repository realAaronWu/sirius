# Manifest admission regression inputs

These Avro object container files are used with a temporary copy of
`paimon_conformance/warehouse/reference.db/append_basic`, snapshot 2.

- `expanded-manifest.avro` replaces the delta manifest. Its one existing ADD
  entry contains 32,768 extra-file strings of 254 bytes each. The 2,999-byte
  file has a Zstd content size of 8,388,787 bytes. `expanded-list.avro`
  replaces the delta manifest list and declares the adjusted file length.
- `fanout-list.avro` replaces the delta manifest list. It contains the original
  reference plus 1,024 references of the same schema, each describing one ADD
  and one DELETE. The corresponding extra files are intentionally absent: the
  test requires the rejection to precede all entry-file opens.
- `alias-entry-list.avro` and `reused-list-entry.avro` each change the
  original delta list's one file reference. The first uses a name beginning with
  `manifest-list-` for an entry file. The other points back to the bound base list.

The Avro records were derived from the original snapshot with fastavro using
Zstandard compression and the sync marker `sirius-588-probe`. Neither Python
nor fastavro is needed to run the C++ tests.
