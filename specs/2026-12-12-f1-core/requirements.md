# F1 Core lib — requirements (tier A; roadmap ACs 06,08,10-15; 11/12 partial)
Scope: detector/internal/{filter,job,queue,scanner}. Not in scope: events backends, +x tracking, cmd wiring, run.sh (F2/F3/orchestrator).
Note: AC texts live in the context doc §8; below is the F1 interpretation (QA to map to the doc).
- R1 filter.Classify(root,path,isExec): relevant = last ext (case-insens.) in .php .phtml .php5 .phar .inc .js .html .htm, or name ends .htaccess; excluded: .log .tmp .swp, `~`, `.#*`, dirs cache/tmp/sessions/session/.cache below doc root; isExec overrides ext+dir exclusions; doc root = `public_html` segment under root, else not relevant. [AC-06, AC-08]
- R2 job.Build/Revalidate: Lstat, regular files only, size, fractional mtime/observed_at; missing=>Gone (silent drop), changed=>Updated, non-regular/escaping=>Invalid; reasons only created|modified|replaced. [AC-13]
- R3 Symlink containment: EvalSymlinks result must stay inside resolved doc root. [AC-10]
- R4 queue: in-memory unbounded FIFO, Push never blocks/drops, Next blocks, RequeueAfter for backoff, Len/HighWater, documented limits. [AC-14]
- R5 scanner client: one persistent AF_UNIX conn, NDJSON, pipelined bounded window, FIFO ack matching, verdict lines skipped, busy => RequeueAfter exp backoff+jitter and send pause, bad_request => drop/no retry, EOF/error/ack-timeout => requeue all in flight + reconnect w/ backoff, Prepare hook before send. [AC-11, AC-12, AC-15 (client part)]
- R6 Tests incl. fake scanner (busy, loss, dup paths, verdicts, bad_request, deleted/replaced, symlink, case, htaccess, exec) and one real-stub integration test observing real busy.
