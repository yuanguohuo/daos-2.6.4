# Raft创世 

把运行raft replica的服务器叫做Replica-Server；

- server/server.go : Start() --> addEngines() --> createEngine() 若是当前服务器上的第一个engine (`idx == 0`)，就会调用configureFirstEngine(); 它会给engine注册一个onStorageReady回调函数，其中调用`sysdb.Start()`；
- 回调函数在Replica-Server上第一个engine的storage format完成之后触发(见instance_exec.go:format()函数)，进而调用`sysdb.Start()`：
    - initRaft()：每个Replica-Server都会执行，初始化stableStore, logStore, snapshotStore等，并创建raft.Raft对象，但不会自动加入raft集群。关于如何加入raft集群，见下一节。
    - bootstrapRaft(): raft集群的创世工作就在这里完成。一个raft集群只需一个Replica-Server执行创世工作，即`db.IsBootstrap()==true`的那个，也就是IP等于`db.cfg.Replicas[0]`的那个(daos_server.yml的access_points中的第一个)。问：`db.cfg.Replicas`会自动排序吗？若不同服务器的daos_server.yml的access_points排序不同，会不会多个服务器都执行创世？答：经测试，会，也就是出现短暂脑裂。虽然随着engine join DAOS集群，脑裂最终可能会消除(见下一节)，但还是不符合raft的原意(只需一个replica bootstrap一次)。**TODO优化：parse daos_server.yml access_points时，做一下排序**；
    - raft创世集群只包含一个replica，即执行创世的那个replica，我们叫它创世replica。见system/raft/raft.go : bootstrapRaft()，参数`genBootstrapCfg(db.replicaAddr)`返回的就是创世replica。可以只format access_points中的第一个Replica-Server，观察验证(修改daos_control.yml的hostlist使其只包含第一个Replica-Server，然后`dmg system leader-query`可以看到leader被选出；并且从daos_server.log看，创世replica确实启动了一个单节点raft集群；不止如此，再format其它非Replica-Server，可以顺利添加到DAOS集群，也可以创建pool，证明但节点raft/management服务正常工作)。一般情况下，同时format所有服务器，包含所有Replica-Server，其它replica很快加入raft集群，见下一节。

# Raft添加Replica

- 如上所说，每个Replica-Server都会调用initRaft (它的第一个Engine format完成之后)：初始化stableStore, logStore, snapshotStore等，并创建raft.Raft对象。由于创世时Configuration没有包含其它replica (raft集群只包含创世replica一个节点)，其它replica不能自动加入。什么时候加入呢？
- 看createEngine()：每个Engine都有一个joinSystem函数(创世replica略不同但后面逻辑一致)，joinSystem函数会调用joinFn --> lib/control/system.go : SystemJoin()，即把engine/rank自己加入daos集群，注意不是加入raft集群 (但附带动作确实加入了raft集群，继续看)。
- JoinReq请求发给raft leader (现在只包含一个创世replica) 处理，会调用 system/raft/database.go : AddMember()函数；进而调用 db.manageVoter(newMember, raftOpAddMember);
- db.manageVoter(newMember, raftOpAddMember): 若请求来自一个非Replica-Server (`!sysdb.IsReplica()`)，do nothing；否则请求来自一个Replica-Server，则调用raft库AddVoter()函数，加入该成员。

zhuhai: 管理服务成员(Replica-Server)和数据服务成员(Engine)耦合太紧！为什么要Engine(data-plane) format之后才加入raft集群？为什么要让Engine加入daos集群的请求(JoinReq)附带管理成员replica加入raft？

猜测是因为在 PMem 场景 (即非 MD-on-SSD 场景)，sysdb 是存储在 SCM 上的，而 SCM 要等到 data-plane 初始化才mount。见: CreateDatabaseConfig() --> cfgGetRaftDir()，若daos_server.yml中没有配置 'control_metadata'，则使用Engines[0]的Scm.MountPoint。而且只对Engines[0]调用函数configureFirstEngine()，因为sysdb可能存储在Engines[0]的SCM上。

# Raft删除Replica

- 回头再看 server/server.go : Start() --> addEngines() --> createEngine() 若是当前服务器上的第一个engine (`idx == 0`)，调用configureFirstEngine()；其中调用 `db.recoverIfReplicasRemoved()`
- db.recoverIfReplicasRemoved(): 重启时，对比logStore以及snapshotStore中的replicas (Set1) 和 daos_server.yml 的 access_points (Set2)，若Set1中的任意成员r在Set2中缺失，则触发RecoverLocalReplica；
- RecoverLocalReplica(raft.RecoverCluster)：以自己为唯一replica，以本地logStore, stableStore, snapshotStore中的信息，强制构造一个snapshot，并以此启动raft集群。例如[A,B,C,D,E] -> [A,B,C]，则A,B,C各自构造一个只包含自己的snapshot并以此启动，各自选举成功 (都只需一票)，所以造成短暂脑裂 (可以复现)。测试中发现脑裂会消除：A的Engine的JoinReq发给B的时候，B就会把A添加成Voter (见前一节)，导致A丢失leader (C同理)。猜测：若碰巧各自只发给自己，则脑裂消除不了？
- 脑裂消除之后，raft集群就只剩[A,B,C]；

zhuhai: 这个设计存疑。按raft文档，raft.RecoverCluster (被RecoverLocalReplica调用) 用于多个机器故障无法修复，raft集群无法形成多数派，不得不以幸存的少数派强制启动的场景。上面的例子，幸存[A,B,C]足以形成多数派，无需强制recover。并且中间有一段时间处于脑裂状态，多各自处理了请求，可能造成数据不一致。

# Raft重启

- 每个Replica-Server的configureFirstEngine(): 仍会执行，但dbExists=true，所以只做：Start() --> db.initRaft() --> raft.NewRaft()；多数派完成这一步，raft服务即已恢复。bootstrapRaft()因为newDB=false所以do nothing；
- 重启时，并不会触发system/raft/database.go:AddMember()，所以也不会重复执行raft.AddVoter();

# 问题

Management Service (MS) 与 Data Plane 的 daos_engine 深度绑定。例如：

- MS的元数据存储在 daos_engine-0 的空间；假如daos_engine有PMem，则使用PMem (有必要吗？这些元数据又不会频繁读写)；假如MD-on-SSD，则放在一个可配置的路径下 (配置项即daos_server.yml的control_metadata)；
- 只有 daos_engine-0 启动之后，才启动 MS (原因如上)；
- MS 成员 (MS Replica) 的加入，要靠daos_engine的加入触发；例如：A,B,C,D 四个服务器，其中A,B,C是access_point。Format时，第一个access_point服务器(例如A)承担bootstrapRaft任务；A的daos_engine-0 format时执行bootstrapRaft，启动一个单节点的raft集群(单节点MS)。B,C的daos_engine format完成时，会向A发起Join请求，这是daos_engine的join请求，本应该和MS无关，但实现上，靠这个请求附带manageVoter功能，把B,C添加到raft集群，成为MS Replica。D的daos_engine format完成时，也会向A发起Join请求，但不触发manageVoter，因为它不是access_point。
- 以后，A,B,C中有一个服务器故障，D也无法加入raft集群(无法成为MS Replica)，因为它的daos_engine已经join过了，当时没有附带manageVoter；
- daos_server.yml的 control_metadata 部分处理麻烦：这个目录既存储 MS元数据 (raft log/fsm/snapshots)，又存储 daos_engine 的元数据。实现上，format 的时候才挂载设备、创建必要目录。假如想提前启动 MS (raft)，format的时候又可能覆盖。总之，MS 和 daos_engine 耦合！
- daos_server重启会导致daos_engine重启；能不能daos_server 重启时，不重启daos_engine呢？有一些麻烦：
    - daos_server 启动daos_engine 之前，为它创建、分配资源，以便管理它，包括：大页内存、nvme，内存/scm, 进程id等；假如daos_server重启而 daos_engine 不重启，daos_server需要在重启之后，根据活着的daos_engine重构这些信息，这是“反向”操作；
    - 它们之间的一些unix socket 连接需要重建；
- exclude daos_engine 会导致 MS 被忽略(虽然没有从raft移除，但其它服务查询 MS 列表，会跳过excluded engine 所在的服务器)；
- 一个daos_server有3中可能：1. MS leader; 2. MS follower; 3. non-MS
    - 很多逻辑需要区分，到底是哪种: 例如engine通过drpc请求 daos_server，daos_server 能不能回复某个请求，取决于它是哪种类型；
    - 个别地方更奇怪：例如 srv.registerEvents()，即使是 "non-MS"，也订阅follower的事件: registerFollowerSubscriptions(src)
    - daos_server 和 daos_engine 之间的 drpc 失败，若它是MS leader，则把 leadership转让出去，见(server/harness.go: newOnDrpcFailureFn函数)；这其实无关 MS 的事！daos_server请求daos_engine(drpc)失败，就返回MS失败，MS再请求别的daos_server (远程grpc)
- GroupUpdate 操作：MS Leader只能发给本地 daos_engine （其实发给任何一个daos_engine都是可以的），这就限制 MS Leader本地必须有daos_engine；丧失灵活性。
- Ceph可以随意重启mon,mgr，daos如何做到？
