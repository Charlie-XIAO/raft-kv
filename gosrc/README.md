# Go Implementation

See [setup instructions](https://pdos.csail.mit.edu/6.824/labs/go.html).

## [Lab 2](https://pdos.csail.mit.edu/6.824/labs/lab-kvsrv1.html): Key/Value Server

```bash
make -C kvsrv/ full           # Run full test suite
make -C kvsrv/ full-race      # With race detector on
make -C kvsrv/ lock-full      # Run full test suite of lock
make -C kvsrv/ lock-full-race # With race detector on
```

<details>
<summary>Test Results</summary>
<p>

<img src="../images/go-kvsrv-tests.png" width="600">
<img src="../images/go-kvsrv-lock-tests.png" width="600">

</p>
</details>

## [Lab 3](https://pdos.csail.mit.edu/6.824/labs/lab-raft1.html): Raft

```bash
make -C raft/ full      # Run full test suite
make -C raft/ full-race # With race detector on
```

Set `RAFT_LOG=1` to enable Raft logging. Set `RAFT_VIZ=1` to enable porcupine visualization of RPCs and other events. Use `python3 porcupine.py` to serve the generated visualization files. Same for the following labs.

<details>
<summary>Test Results</summary>
<p>

<img src="../images/go-raft-tests-1.png" width="600">
<img src="../images/go-raft-tests-2.png" width="600">
<img src="../images/go-raft-tests-3.png" width="600">
<img src="../images/go-raft-tests-4.png" width="600">

</p>
</details>

## [Lab 4](https://pdos.csail.mit.edu/6.824/labs/lab-kvraft1.html): Fault-tolerant Key/Value Service

```bash
make -C kvraft/ full      # Run full test suite
make -C kvraft/ full-race # With race detector on
```

<details>
<summary>Test Results</summary>
<p>

<img src="../images/go-kvraft-tests-1.png" width="600">
<img src="../images/go-kvraft-tests-2.png" width="600">
<img src="../images/go-kvraft-tests-3.png" width="600">
<img src="../images/go-kvraft-tests-4.png" width="600">
<img src="../images/go-kvraft-tests-5.png" width="600">

</p>
</details>

## [Lab 5](https://pdos.csail.mit.edu/6.824/labs/lab-shard1.html): Sharded Key/Value Service

```bash
make -C shardkv/ full      # Run full test suite
make -C shardkv/ full-race # With race detector on
```
