# System (dmg system)

- Join(context.Context, *JoinReq) (*JoinResp, error)
    - Join the server described by JoinReq to the system.
    - module: mgmt_system.go
    - request-to: ms-leader
    - mgmt-only (server->mgmt)
          daos_server 向 ms-leader 请求加入它的engine;
          ms-leader处理；
    - refactor: 无需修改；

- ClusterEvent(context.Context, *shared.ClusterEventReq) (*shared.ClusterEventResp, error)
    - ClusterEvent notify MS of a RAS event in the cluster.
    - module: mgmt_system.go
    - request-to: ms-leader
    - mgmt-only (server->mgmt)
          daos_server 向 ms-leader 发送RAS event
          ms-leader处理；
    - refactor: 无需修改；daos_mgmt需要实现pubsub系统

- LeaderQuery(context.Context, *LeaderQueryReq) (*LeaderQueryResp, error)
    - LeaderQuery provides a mechanism for clients to discover the system's current Management Service leader
    - module: mgmt_system.go
    - request-to: system (should be changed to ms-replica or even ms-leader) 
    - mgmt-only (admin->mgmt)
          管理员/agent查询ms-leader以及所有replicas
          ms-leader本地查询
    - refactor: 无需修改；

- GetAttachInfo(context.Context, *GetAttachInfoReq) (*GetAttachInfoResp, error)
    - Get the information required by libdaos to attach to the system.
    - module: mgmt_system.go
    - request-to: ms-replica
    - mgmt-only (agent->mgmt)
          管理员/agent查询DAOS系统 (和SystemQuery的区别？)
          ms-leader本地查询
    - refactor: 无需修改；但mgmt serivce要增加维护clientNetworkHint的功能；


- SystemQuery(context.Context, *SystemQueryReq) (*SystemQueryResp, error)
    - Query DAOS system status
    - module: mgmt_system.go
    - request-to: ms-replica
    - mgmt-only (agent/admin->mgmt)
          管理员/agent查询DAOS系统 (和GetAttachInfo的区别？)
            1. 通过svc.resolveRanks查询涉及的ranks/hosts (ms-leader本地查询)
            2. 通过svc.membership.Members()查询涉及的ranks对应的engine members详细info
            3. 在本地查询其它信息：clientNetworkHint, DataVersion等
    - refactor: 无需修改；但mgmt serivce要增加维护clientNetworkHint的功能；


- SystemStop(context.Context, *SystemStopReq) (*SystemStopResp, error)
    - Stop DAOS system (shutdown data-plane instances)
    - module: mgmt_system.go
    - request-to: ms-leader
    - both-mgmt-and-server  -- already implemented
          管理员启动一些ranks或者一些host上的ranks
            1. 通过svc.getFanout()获取涉及的所有ranks；
            2. fanout调用control.StopRanks，ctl grpc接口
    - refactor: 无需修改；这本身就是
            daos_mgmt ----grpc----> daos_server ------drpc------> daos_engine
                        ctl.StopRanks (fanout)

- SystemStart(context.Context, *SystemStartReq) (*SystemStartResp, error)
    - Start DAOS system (restart data-plane instances)
    - module: mgmt_system.go
    - request-to: ms-leader
    - both-mgmt-and-server  -- already implemented
          管理员启动一些ranks或者一些host上的ranks
            1. 通过svc.getFanout()获取涉及的所有ranks；
            2. fanout调用ctl.StartRanks()，ctl grpc接口
    - refactor: 无需修改，这本身就是
            daos_mgmt ----grpc----> daos_server ------drpc------> daos_engine
                       ctl.StartRanks (fanout)

- SystemExclude(context.Context, *SystemExcludeReq) (*SystemExcludeResp, error)
    - Exclude DAOS ranks
    - module: mgmt_system.go
    - request-to: ms-leader
    - both-mgmt-and-server
          管理员显示地标记某些ranks或者某些host上的ranks为AdminExcluded状态。
            1. 通过svc.getFanout()获取涉及的所有ranks；但不是为了调用svc.rpcFanout()
            2. 对每个涉及的rank，调用 svc.sysdb.UpdateMember()，这是一个raft-update操作
            3. svc.reqGroupUpdate(ctx, false): 触发一个GroupUpdate操作。
    - refactor: 无需修改；但依赖的GroupUpdate需要实现：
            daos_mgmt ----grpc----> daos_server ------drpc------> daos_engine

- SystemDrain(context.Context, *SystemDrainReq) (*SystemDrainResp, error)
    - Drain or reintegrate DAOS ranks from all pools
    - module: mgmt_system.go
    - request-to: ms-leader
    - both-mgmt-and-server
          ms-leader接收到mgmtpb.SystemDrainReq (其中可能包含2种操作之一：reintegrate/drain)
            1. svc.refuseUnavailableRanks: 不涉及grpc/drpc，验证请求的ranks/hosts是否存在
            2. svc.getPoolRanksDisabled/svc.getPoolRanksEnabled -> getPoolRanks -> queryPool -> PoolQuery:
               通过drpc查询本地daos_engine;
               最终得到SystemDrain请求涉及的所有pool以及各个pool的ranks;
            3. getPoolRanksResps -> control.PoolReintegrate/control.PoolDrain -> 再次通过grpc发请求给ms-leader(即自己):
               即针对每个涉及的pool，向ms-leader(自己)发mgmtpb.PoolReintReq/mgmtpb.PoolDrainReq
               复用pool的管理接口
               代价是再次通过grpc调用ms-leader(自己)
    - refactor: 无需修改；但依赖的mgmtSvc.PoolReintegrate/mgmtSvc.PoolDrain/mgmtSvc.PoolQuery等需要实现
            daos_mgmt ----grpc----> daos_server ------drpc------> daos_engine

- SystemErase(context.Context, *SystemEraseReq) (*SystemEraseResp, error)
    - Erase DAOS system database prior to reformat
    - module: mgmt_system.go
    - request-to: ms-replica
    - both-mgmt-and-server
          ms-leader接收到mgmtpb.SystemEraseReq
            1. svc.getFanout(&mgmtpb.SystemQueryReq{}) 获取系统所有ranks 
            2. fanout调用ResetFormatRanks, ctl grpc接口
    - refactor: 无需修改，这本身就是
            daos_mgmt ----grpc----> daos_server ------drpc------> daos_engine
                        ctl.ResetFormatRanks (fanout)

- SystemCleanup(context.Context, *SystemCleanupReq) (*SystemCleanupResp, error)
    - Clean up leaked resources for a given node
    - module: mgmt_system.go
    - request-to: ms-leader
    - both-mgmt-and-server
          Signal to the data plane to find all resources associated with a given machine and release them. This includes releasing
          all container and pool handles associated with the machine.
          ms-leader接收到mgmtpb.SystemCleanupReq
            1. svc.sysdb.PoolServiceList: 列出所有pool以及它们的svc-replicas (就是存储pool元数据的rank，使用C语言raft)
            2. 对于每个pool, 通过drpc调用本地daos_engine的 drpc.MethodPoolEvict
    - refactor: 需要修改；可以依赖PoolEvict，具体是
          第2步：对于每个pool，再次调用ms-leader的PoolEvict 类似于SystemDrain，复用pool的管理接口，代价是再次通过grpc调用ms-leader(自己)
          PoolEvict反正也需要refactor；
          grpc接口无需修改；

- SystemSetAttr(context.Context, *SystemSetAttrReq) (*DaosResp, error)
    - Set a system attribute or attributes.
    - module: mgmt_system.go
    - request-to: ms-leader
    - mgmt-only
          ms-leader直接设置attr (raft-update操作)；
          和SystemSetProp的区别？attr是系统的；property是user-visible的
    - refactor: 无需修改

- SystemGetAttr(context.Context, *SystemGetAttrReq) (*SystemGetAttrResp, error)
    - Get a system attribute or attributes.
    - module: mgmt_system.go
    - request-to: ms-replica
    - mgmt-only
          ms-leader直接读取attr (raft-read操作??)
    - refactor: 无需修改

- SystemSetProp(context.Context, *SystemSetPropReq) (*DaosResp, error)
    - Set a system property or properties.
    - module: mgmt_system.go
    - request-to: ms-leader
    - mgmt-only
          ms-leader直接设置property (raft-update操作)；
          和SystemSetAttr的区别？attr是系统的；property是user-visible的
    - refactor: 无需修改

- SystemGetProp(context.Context, *SystemGetPropReq) (*SystemGetPropResp, error)
    - Get a system property or properties.
    - module: mgmt_system.go
    - request-to: ms-replica
    - mgmt-only
          ms-leader直接读取property (raft-read操作??)
    - refactor: 无需修改

# Pool (dmg pool)

所有pool管理接口，**除了ListPools**，都要refactor成：
            daos_mgmt ----grpc----> daos_server ------drpc------> daos_engine

- ListPools(context.Context, *ListPoolsReq) (*ListPoolsResp, error)
    - List all pools in a DAOS system: basic info: UUIDs, service ranks.
    - module: mgmt_pool.go
    - request-to: ms-replica


- PoolCreate(context.Context, *PoolCreateReq) (*PoolCreateResp, error)
    - Create a DAOS pool allocated across a number of ranks
    - module: mgmt_pool.go
    - request-to: ms-leader

- PoolDestroy(context.Context, *PoolDestroyReq) (*PoolDestroyResp, error)
    - Destroy a DAOS pool allocated across a number of ranks.
    - module: mgmt_pool.go
    - request-to: ms-leader

- PoolEvict(context.Context, *PoolEvictReq) (*PoolEvictResp, error)
    - Evict a DAOS pool's connections.
    - module: mgmt_pool.go
    - request-to: ms-leader

- PoolExclude(context.Context, *PoolExcludeReq) (*PoolExcludeResp, error)
    - Exclude a pool target.
    - module: mgmt_pool.go
    - request-to: ms-leader

- PoolDrain(context.Context, *PoolDrainReq) (*PoolDrainResp, error)
    - Drain a pool target.
    - module: mgmt_pool.go
    - request-to: ms-leader

- PoolExtend(context.Context, *PoolExtendReq) (*PoolExtendResp, error)
    - Extend a pool.
    - module: mgmt_pool.go
    - request-to: ms-leader

- PoolReintegrate(context.Context, *PoolReintReq) (*PoolReintResp, error)
    - Reintegrate a pool target.
    - module: mgmt_pool.go
    - request-to: ms-leader

- PoolQuery(context.Context, *PoolQueryReq) (*PoolQueryResp, error)
    - PoolQuery queries a DAOS pool.
    - module: mgmt_pool.go
    - request-to: ms-replica

- PoolQueryTarget(context.Context, *PoolQueryTargetReq) (*PoolQueryTargetResp, error)
    - PoolQueryTarget queries a DAOS storage target.
    - module: mgmt_pool.go
    - request-to: ms-replica

- PoolSetProp(context.Context, *PoolSetPropReq) (*PoolSetPropResp, error)
    - Set a DAOS pool property.
    - module: mgmt_pool.go
    - request-to: ms-leader

- PoolGetProp(context.Context, *PoolGetPropReq) (*PoolGetPropResp, error)
    - Get a DAOS pool property list.
    - module: mgmt_pool.go
    - request-to: ms-replica

- PoolGetACL(context.Context, *GetACLReq) (*ACLResp, error)
    - Fetch the Access Control List for a DAOS pool.
    - module: mgmt_pool.go
    - request-to: ms-replica

- PoolOverwriteACL(context.Context, *ModifyACLReq) (*ACLResp, error)
    - Overwrite the Access Control List for a DAOS pool with a new one.
    - module: mgmt_pool.go
    - request-to: ms-leader

- PoolUpdateACL(context.Context, *ModifyACLReq) (*ACLResp, error)
    - Update existing the Access Control List for a DAOS pool with new entries.
    - module: mgmt_pool.go
    - request-to: ms-leader

- PoolDeleteACL(context.Context, *DeleteACLReq) (*ACLResp, error)
    - Delete an entry from a DAOS pool's Access Control List.
    - module: mgmt_pool.go
    - request-to: ms-leader

- PoolUpgrade(context.Context, *PoolUpgradeReq) (*PoolUpgradeResp, error)
    - PoolUpgrade queries a DAOS pool.
    - module: mgmt_pool.go
    - request-to: ms-leader

# Container (dmg cont)

都要refactor成：
    daos_mgmt ----grpc----> daos_server ------drpc------> daos_engine

- ListContainers(context.Context, *ListContReq) (*ListContResp, error)
    - List all containers in a pool
    - module: mgmt_cont.go
    - request-to: ms-replica

- ContSetOwner(context.Context, *ContSetOwnerReq) (*DaosResp, error)
    - Change the owner of a DAOS container
    - module: mgmt_cont.go
    - request-to: ms-replica

# Check (dmg check)

- SystemCheckEnable(context.Context, *CheckEnableReq) (*DaosResp, error)
    - Enable system check mode: puts the system in checker mode.
    - module: mgmt_check.go
    - request-to: ms-leader
    - mgmt-only
          1. ms-leader 设置一个property (见前文)
          2. 然后调用SystemStart: restart all of the ranks so that they join in checker mode.
    - refactor: 无需修改；依赖SystemStart

- SystemCheckDisable(context.Context, *CheckDisableReq) (*DaosResp, error)
    - Disable system check mode: turns off checker mode for the system.
    - module: mgmt_check.go
    - request-to: ms-leader
          1. ms-leader 设置一个property (见前文)
          2. 然后调用SystemStop: Stop all of the ranks that are currently running in checker mode.
             不需要把那些rank启动？需要admin手动SystemStart?
    - refactor: 无需修改；依赖SystemStop

- SystemCheckSetPolicy(context.Context, *CheckSetPolicyReq) (*DaosResp, error)
    - Set system check properties
    - module: mgmt_check.go
    - request-to: ms-leader
    - mgmt-only
          1. 合并系统中之前设置的policy
          2. 设置一个Policies property(见前文property)
          SystemCheckSetPolicy应该可以多次调用，但不生效，直到SystemCheckStart
    - refactor: 无需修改；

- SystemCheckGetPolicy(context.Context, *CheckGetPolicyReq) (*CheckGetPolicyResp, error)
    - Query system check properties
    - module: mgmt_check.go
    - request-to: ms-leader
    - mgmt-only
          只是查询
    - refactor: 无需修改；

- SystemCheckStart(context.Context, *CheckStartReq) (*CheckStartResp, error)
    - Initiate a system check: starts a system check. The checker must be explicitly enabled (见SystemCheckEnable)
    - module: mgmt_check.go
    - request-to: ms-leader
    - both-mgmt-and-server
          1. ms-leader接收一个mgmtpb.CheckStartReq；里面包含一些 CheckInconsistPolicy 以及目标 Ranks
          2. 合并系统中之前设置的policy (见SystemCheckSetPolicy)
          3. 设置一个Policies property(见前文property)
          4. makePoolCheckerCall: 通过drpc调用daos_engine (drpc.MethodCheckerStart)
    - refactor: 需要修改；
          daos_mgmt ----grpc----> daos_server ------drpc------> daos_engine
                    CheckerStart             drpc.MethodCheckerStart

- SystemCheckStop(context.Context, *CheckStopReq) (*CheckStopResp, error)
    - Stop a system check
    - module: mgmt_check.go
    - request-to: ms-leader
    - both-mgmt-and-server
          只有1步：makePoolCheckerCall 通过drpc调用daos_engine (drpc.MethodCheckerStop)
    - refactor: 需要修改；
          daos_mgmt ----grpc----> daos_server ------drpc------> daos_engine
                    CheckerStop             drpc.MethodCheckerStop

- SystemCheckQuery(context.Context, *CheckQueryReq) (*CheckQueryResp, error)
    - Query a system check
    - module: mgmt_check.go
    - request-to: ms-leader
    - both-mgmt-and-server
          1. makePoolCheckerCall 通过drpc调用daos_engine (drpc.MethodCheckerQuery)
          2. svc.sysdb.GetCheckerFindings.  Collect saved older reports
    - refactor: 需要修改；
          daos_mgmt ----grpc----> daos_server ------drpc------> daos_engine
                    CheckerQuery            drpc.MethodCheckerQuery

- SystemCheckRepair(context.Context, *CheckActReq) (*CheckActResp, error)
    - Send the desired action to repair an inconsistency. repairs a previous checker finding.
    - module: mgmt_check.go
    - request-to: ms-leader
    - both-mgmt-and-server
          1. GetCheckerFinding: 根据finding Seq 查找 finding 
          2. 通过drpc调用daos_engine (drpc.MethodCheckerAction)
    - refactor: 需要修改；
          daos_mgmt ----grpc----> daos_server ------drpc------> daos_engine
                    CheckerAction           drpc.MethodCheckerAction

# Fault-Inject 

debug使用；release-build不编译该模块。见cmd/dmg/main.go
type cliOptions struct {
    ...
    faultsCmdRoot  // compiled out for release builds
}

- FaultInjectReport(context.Context, *chk.CheckReport) (*DaosResp, error)
    - Fault injection handlers are only implemented in non-release builds. FaultInjectReport injects a checker report.
    - module: mgmt_fi.go
    - request-to: ms-leader
    - mgmt-only
          developer注入CheckReport?
          只有1步：svc.sysdb.AddCheckerFinding，把finding设置到sysdb
    - refactor: 无需修改

- FaultInjectPoolFault(context.Context, *chk.Fault) (*DaosResp, error)
    - FaultInjectPoolFault creates a pool fault for testing the checker.
    - module: mgmt_fi.go
    - request-to: ms-leader
    - both-mgmt-and-server
          1. ms-leader接收到chkpb.Fault请求，里面包含poolID，以及fault-class (chkpb.CheckInconsistClass_CIC_POOL_BAD_LABEL/chkpb.CheckInconsistClass_CIC_POOL_NONEXIST_ON_ENGINE)
          2. 根据poolID，查询sysdb，得到pool的详细信息，包括pool的svc-replicas (就是存储pool元数据的rank，使用C语言raft)
          3. 通过drpc调用daos_engine，根据fault-class不同，执行不同的操作：
             chkpb.CheckInconsistClass_CIC_POOL_BAD_LABEL:  drpc.MethodPoolSetProp
             chkpb.CheckInconsistClass_CIC_POOL_NONEXIST_ON_ENGINE： drpc.MethodPoolDestroy
    - refactor: 需要修改 (复用PoolSetProp/PoolDestroy)；
          daos_mgmt ----grpc----> daos_server ------drpc------> daos_engine
                       mgmtpb.PoolSetPropReq
                       mgmtpb.PoolDestroyReq

- FaultInjectMgmtPoolFault(context.Context, *chk.Fault) (*DaosResp, error)
    - module: mgmt_fi.go
    - request-to: ms-leader
    - mgmt-only
          1. ms-leader接收到chkpb.Fault请求，里面包含poolID，以及fault-class (chkpb.CheckInconsistClass_CIC_POOL_BAD_LABEL/chkpb.CheckInconsistClass_CIC_POOL_BAD_SVCL/chkpb.CheckInconsistClass_CIC_POOL_NONEXIST_ON_MS)
          2. 根据poolID，查询sysdb，得到pool的详细信息，包括pool的svc-replicas (就是存储pool元数据的rank，使用C语言raft)
          3. 根据fault-class不同，执行不同的操作，都是sysdb的操作，不涉及grpc/drpc
    - refactor: 无需修改
