# Real pg_control files

`pg_control_16`, `pg_control_17` and `pg_control_19` are the unmodified
`global/pg_control` (8192 bytes) of a fresh cluster made by each major's own
`initdb`, on the CI lanes (Ubuntu 24.04, PGDG packages), 2026-12-06:

    initdb -D <dir> -U postgres --auth=trust

| file | server (`postgres --version`)                 | pg_control version | sha256 |
|------|-----------------------------------------------|--------------------|--------|
| `pg_control_16` | 16.16 (Ubuntu 16.16-1.pgdg24.04+1) | 1300 | `e4bc38aa72626433486f12679567df99d7a0dcccfe1139d8f6c325895524100d` |
| `pg_control_17` | 17.12 (Ubuntu 17.12-1.pgdg24.04+1) | 1700 | `50fec14d288aead71e059e311ddbe5b10b311914b1f9b9f9669afdab974ff17e` |
| `pg_control_19` | 19.0 (Ubuntu 19.0-2.pgdg24.04+1)   | 1905 | `e47fe88323014ef12aa93e17be654b82e14fe27786881960a6a3d521a53ea36e` |

They were read out of the CI job log (a temporary test logged each file in
base64 next to the server version), decoded and committed byte for byte. The
commit that produced them is `2453770cb4346ef0a25d67eddb8fcfbf87f9c3d1` (the
temporary generation push on `feat/pg19`, CI run on that SHA; the generator is
not in the final tree). No byte was written by hand.

To regenerate one: run that major's `initdb` as above and copy
`<dir>/global/pg_control`. The system identifier and the creation time differ
on every run, so a regenerated file has another hash; the version number and
the geometry (16 MiB segments, 8192-byte WAL blocks) do not.

`TestPG_RealControlFilesOfThreeMajors` (build tag `pgintegration`) runs the
lane's real `pg_controldata` on all three: the lane's own major is accepted, the
other two are refused with `errControlVersion`. The behaviour of a foreign-major
`pg_controldata` (exit status, warnings) is logged by that test on each lane.
