# Open-file limit

A service built on `run_app` raises its soft limit on open files to the hard one at start, up to 1,048,576, or 10,240 on macOS. It logs one line with both numbers, and nothing when there is no room to raise it. When the OS turns the new limit down it logs a warning and runs on with the old one. Windows has no such limit.

Docker can start a container with a soft limit of 1,024 and a hard one of 524,288. Without the raise, a listener that allows 10,000 connections fails near 1,000.

On Linux `process_max_fds` is the soft limit, so the room left is that less `process_open_fds` ([metrics.md](../core-pillars/metrics.md)). The open count takes a file to read, so it stops moving once there are none left.

## A child process keeps it

A program the service starts has the raised limit too. That slows one that closes every descriptor up to the limit as it starts, and breaks one that gives `select` a descriptor past 1,023. A service that starts one can leave the limit alone:

```yaml
open_files:
  raise_limit: false
```

Any other key in the section stops the service at start.
