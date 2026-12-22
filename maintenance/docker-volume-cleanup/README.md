# docker-volume-cleanup

Removes dangling anonymous Docker volumes on an Airflow host in batches, with progress output.

## Why volumes pile up
Some images declare a `VOLUME`, often inherited from a base image. Older `rocker` R images, for example, declare `/home/rstudio/kitematic`. Every container started from such an image creates an anonymous volume. Airflow's `DockerOperator` with `auto_remove` removes the container but not its volumes (`remove_container` is called without `v=True`), so each task run leaves one orphaned volume behind.

Over time this can reach hundreds of thousands of volumes. Docker commands slow down, and tools that list every volume (such as the PyCharm Docker plugin) run out of memory.

To see which images on a host declare volumes:
```
docker image inspect --format '{{.RepoTags}} {{.Config.Volumes}}' $(docker images -q) | grep -v 'map\[\]'
```

## One-time cleanup
`docker volume prune -f` also works, but on a host with a very large number of volumes it shows no progress and can't be stopped cleanly. `volume_cleanup.sh`:
- removes only **anonymous** volumes (64-character hex names) that are dangling; named volumes are never touched
- prints the remaining count before each batch
- can be stopped with Ctrl+C at any time and rerun to continue
- logs volumes Docker refused to remove to `~/volume_cleanup_errors.log`, and stops if a pass removes nothing

```
# first, check for named dangling volumes (review them by hand if this isn't 0)
docker volume ls -qf dangling=true | grep -cvE '^[0-9a-f]{64}$'

# time a small batch to estimate the total
time (docker volume ls -qf dangling=true | grep -E '^[0-9a-f]{64}$' | head -n 1000 \
      | xargs -r -n 200 docker volume rm > /dev/null)

# run in tmux so it survives a dropped SSH session
tmux new -s volclean
./volume_cleanup.sh 20000 | tee -a ~/volume_cleanup.log
```
The argument is the batch size (default 20000). Use a smaller batch for more frequent stop points while Airflow is busy. If the script stops with "no progress", check the error log, then rerun it.

**Deleted volumes can't be recovered.** Docker refuses to remove a volume that is attached to a container, so only orphans are affected.

## Prevent it coming back
Add a daily prune to the crontab of a user who can run `docker`:
```
0 3 * * * docker volume prune -f >> $HOME/volume_prune_cron.log 2>&1
```
On Docker 23 and later, `docker volume prune` removes only anonymous volumes unless `-a` is given. Confirm with `docker volume prune --help`. The long-term fix is to rebuild affected images on a base that doesn't declare a `VOLUME`.

## Tests
Offline tests use a fake `docker` on `PATH`, so no Docker engine is needed. Run from the repo root (Git Bash works on Windows):
```
bash maintenance/docker-volume-cleanup/tests/test_volume_cleanup.sh
```

Maintained by the DIT Data and Engineering division.
