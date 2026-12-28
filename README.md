<!-- SPDX-License-Identifier: Apache-2.0 -->
<!-- Copyright 2026 Gluesys Co., Ltd. -->

# daos-csi

CSI driver for DAOS. node 플러그인은 dfuse 로 RWX PV 를 마운트하고, controller 는 `DaosContainer`
생성 = PV 로 대응한다. StorageClass 파라미터로 oclass / chunk-size / rd_fac 을 노출한다
(lmcache-daos 실측 기본값: chunk 4 MiB, `RP_2GX`).

이 저장소가 지키는 규칙(모든 exastor K8s 저장소 공통):
1. **CRD 가 유일한 관리 API.** 어플라이언스 REST/UI 와 코드를 공유하지 않는다.
2. **두 번째 SSoT 를 만들지 않는다.** 원하는 상태 = CR spec, 실제 상태 = DAOS MS DB·메트릭. operator 는 비교만 한다.
3. **파괴적 작업 자동화 금지.** `storage format`/wipe/재포맷은 사람 승인(어노테이션) 없이 실행하지 않는다.
4. **upstream-first.** 패치는 먼저 daos-stack / ai-dynamo/nixl / LMCache 로 보낸다.

## 상태
- **Phase 2 #2·#1·#3 (2026-09-15)**: Go 드라이버 `cmd/daos-csi`(`--mode controller|node|all`).
  - Controller: `CreateVolume` → `DaosContainer` CR(PV 이름 = CR 이름 = 볼륨 ID) 생성 후 operator 가 `status.ready` 를 올릴 때까지 대기
    (예산 초과 시 `Unavailable` 로 provisioner 재시도). `DeleteVolume` → `destroy-approved` 어노테이션 + CR 삭제(`destroyOnDelete=false` 면 orphan).
    StorageClass 파라미터: `pool`(필수), `oclass`, `dirOclass`, `chunkSize`, `rdFac`, `csum`, `namespace`, `property.<k>`.
  - Node: 볼륨당 dfuse 프로세스(ADR-csi-001), staging/target bind, 상태 파일로 재시작 복구. block 볼륨 미지원.
  - `kubernetes-csi/csi-test` sanity 가 가짜 마운터·CR 클라이언트로 통과한다(`go test ./...`).
- 뼈대는 kubernetes-csi `csi-driver-host-path` 구조를 따른다. 선행 사례(tkokamo/csi-driver-daos, saikat-royc/daos-csi-driver)는 참고만.
- operator CRD 는 unstructured 로 다룬다(비공개 모듈 의존 회피). 필드 계약: `daos.gluesys.com/v1alpha1 DaosContainer{spec.poolRef,label,type,
  fileOclass,dirOclass,chunkSize,redundancyFactor,checksum,properties; status.uuid,poolUUID,ready,conditions[Ready]}`, `DaosPool{spec.systemRef; status.uuid,label,freeBytes}`.

## 사용
```bash
make build            # bin/daos-csi
make test             # 단위 + csi-sanity
make image            # exastor/daos-csi/daos-csi (daos-client 베이스: dfuse, fusermount3)
kubectl apply -k deploy/   # CSIDriver, controller Deployment(csi-provisioner), node DaemonSet(registrar + agent 사이드카), StorageClass 예시
```
StorageClass 예시(`deploy/storageclass.yaml`): `provisioner: daos.csi.gluesys.com`, `parameters: {pool: kv, oclass: RP_2GX, chunkSize: "4194304", csum: crc32}`,
`reclaimPolicy: Delete`. PVC 는 RWX/RWO 모두 같은 dfuse 마운트다.

## 실장비 검증 (2026-09-15, daos_ci)
`daos-csi:0.1.0` 노드 모드를 podman 으로 띄우고(호스트 `daos_agent` 소켓 마운트) `csi-check --pool optest --container optest-c`:
NodeStageVolume 1.06s(dfuse over ofi+verbs) → Publish → 쓰기·읽기 → Unpublish → Unstage ALL PASS, 컨테이너 재시작 후 상태 파일로 재마운트 확인.
자세한 기록은 daos-operator `doc/testbed-2026-09-15.md`. 주의: 기본 oclass RP_2GX/RP_2G1 은 서버 노드 2대 이상에서만 생성된다.

## 용량 관측 (#5)
- **`NodeGetVolumeStats`**(GET_VOLUME_STATS): dfuse 마운트에 `statfs` 를 해서 바이트와 아이노드를 보고한다. kubelet 이 이 값을
  `kubelet_volume_stats_*` 메트릭으로 내보내므로 PVC 사용량이 대시보드에 나온다. DAOS 는 컨테이너 쿼터가 없어 **풀 수치가 곧 앱이 쓸 수 있는 값**이다.
  dfuse 가 죽은 마운트는 여기서 ENOTCONN 으로 드러나며 오류로 보고한다(CSI 1.13 이 VolumeCondition 필드를 없앴다).
  같은 상태를 `NodeGetVolumeHealth`(GET_VOLUME_HEALTH, CSI 1.13 알파)가 `INACCESSIBLE`·`MountLost` 로 보고한다. 아래 "dfuse 가 죽었을 때" 참고.
- **`GetCapacity`**(GET_CAPACITY): StorageClass 의 `pool` 파라미터로 `DaosPool.status.freeBytes` 를 보고한다.
  external-provisioner 를 `--enable-capacity` 로 돌리면 CSIStorageCapacity 객체가 만들어져 스케줄러가 참고한다. 풀 이름이 없거나
  아직 uuid 가 없으면 0 을 보고한다(추측하지 않는다).
- csi-sanity 38건 통과(기능을 광고하면 sanity 가 해당 검사를 추가로 돈다).

## 스냅샷 (CREATE_DELETE_SNAPSHOT)
- `CreateSnapshot` → 원본 볼륨의 DaosContainer 에 대해 `DaosContainerSnapshot` CR(이름 = CSI 스냅샷 이름 `snapshot-<uid>`)을 만들고,
  daos-operator 가 찍어서 `status.ready`·`status.epoch` 를 채우면 `ReadyToUse` 로 보고한다. 아직이면 `ReadyToUse=false` 로
  돌려주고 csi-snapshotter 가 다시 묻는다. `DeleteSnapshot` → `destroy-approved` + CR 삭제(DAOS 스냅샷 제거).
  그 스냅샷에서 복원한 볼륨이 남아 있으면 `FailedPrecondition` 으로 거부한다(마운트 밑에서 epoch 를 지우지 않는다).
  같은 이름의 스냅샷 CR 이 같은 이름으로 다시 만든 원본 컨테이너가 아닌 옛 컨테이너(UUID 다름)의 것이면 `AlreadyExists`.
- **복원(`dataSource: VolumeSnapshot`)은 접근 모드로 갈린다.** DAOS 2.8 은 롤백이 없다(`daos_cont_rollback` = -DER_NOSYS).
  - 읽기 전용(`ReadOnlyMany`/`ReadOnlyOnce` 만): 새 컨테이너를 만들지 않고 원본 컨테이너의 그 스냅샷을 `dfuse --snap-epoch` 로
    마운트한다(볼륨 속성 `snapshotEpoch`, 복사 없음, 즉시). 복원 볼륨을 지워도 원본 컨테이너는 그대로다.
    볼륨을 돌려주기 **전에** 스냅샷 CR 에 주석 `csi.daos.gluesys.com/volume.<볼륨>` 으로 기록한다 — PV 가 저장되기 전에
    `DeleteSnapshot` 이 와도 거부되고, `ValidateVolumeCapabilities` 와 이름 멱등성(같은 이름·다른 스냅샷 = `AlreadyExists`)도
    이 기록으로 판단한다. `DeleteVolume` 이 기록을 지운다(PV 가 끝내 안 생긴 기록은 주석을 손으로 지우면 풀린다).
  - 쓰기 가능(그 밖의 모드): StorageClass 의 풀에 새 DaosContainer 를 `spec.restoreFrom.snapshotRef` 와 함께 만들고,
    daos-operator 가 스냅샷을 `dfuse --snap-epoch` 로 읽어 `daos fs copy` 로 채운 뒤에야 Ready 가 된다(전체 복사 — 데이터 크기만큼
    시간과 공간이 든다). 복사가 끝날 때까지 `CreateVolume` 은 `Unavailable` 로 돌려주고 provisioner 가 다시 묻는다. 복사본은 독립된
    컨테이너라 스냅샷을 지워도 남는다. 스냅샷과 같은 네임스페이스(드라이버 `--namespace` 또는 StorageClass `namespace`)에만 만들 수
    있다. daos-operator 에 `restoreFrom` 이 있어야 한다.
- 드라이버 `--namespace` 밖(StorageClass `namespace`)에 만든 볼륨의 ID 는 `<ns>/<이름>` 이다(스냅샷·삭제가 ID 만 받으므로).
  노드의 스테이징·상태 파일 경로에서는 `/` 를 `~` 로 바꾼다.
- 필요한 것: VolumeSnapshot CRD 와 snapshot-controller(kubernetes-csi/external-snapshotter, 클러스터에 한 번), controller 의
  `csi-snapshotter` 사이드카(`deploy/controller.yaml`), `deploy/volumesnapshotclass.yaml`(kustomization 밖 — CRD 가 있어야 적용된다).

## 용량 제한 (spaceLimit) · 볼륨 확장
- `CreateVolume` 은 PVC 요청 크기를 DaosContainer `spec.spaceLimit` 으로 넘긴다(StorageClass `spaceLimit: "false"` 면 넘기지 않는다).
  daos-operator 가 `daos cont query` 로 판을 보고, **exastor 확장판 DAOS** 일 때만 `space_limit` 컨테이너 쿼터를 건다(새 컨테이너는
  한도가 걸린 뒤 Ready). **상류 DAOS 는 컨테이너 쿼터가 없어** 무시되고 operator 가 `SpaceLimit=Unsupported` 로 알린다 — 용량은 풀 단위.
- `ControllerExpandVolume`(EXPAND_VOLUME, 온라인): DaosContainer 의 용량 기록과, `spaceLimit` 이 있으면 그 값을 새 크기로 바꾼다.
  operator 가 마운트된 채로 `set-prop` 한다. 늘리기만 한다(늦게 온 더 작은 요청은 한도를 줄이지 않는다, 충돌 재시도 안에서 비교·기록).
  한도가 있으면 operator 가 DAOS 에 적용(`status.appliedSpaceLimit`)한 뒤에야 성공을 돌려준다 — 아직이면 `Unavailable`(resizer 가
  다시 묻는다), `ApplyFailed` 면 오류, 상류판(`SpaceLimit=Unsupported`)이면 기다리지 않는다. 노드 단계는 없다(dfuse 는 크기 조정이 없다). 스냅샷 읽기 전용 볼륨은 컨테이너가 없어 늘릴 수 없다(NotFound).
  `deploy/controller.yaml` 의 `csi-resizer` 사이드카와 StorageClass `allowVolumeExpansion: true` 가 필요하다.

## 볼륨 루트 소유자 (rootUID·rootGID·rootMode)
- 새 컨테이너의 루트 디렉터리는 `root:root 0755` 다. 계정 UID 로 도는 파드는 읽기만 되고 쓰지 못한다.
- StorageClass `rootUID`·`rootGID`(숫자)·`rootMode`(8진수)를 주면, 노드 플러그인이 `NodeStageVolume` 에서 dfuse 마운트의 루트에
  그 소유자와 권한을 건다. **루트가 아직 `root:root` 일 때만** 바꾼다 — 나중에 누가 바꾼 소유자를 되돌리지 않고, 스냅샷에서 복원한
  볼륨은 복사된 소유자를 그대로 둔다. 읽기 전용 스테이지와 스냅샷 보기는 건드리지 않는다.
- 진행 상태는 볼륨 루트의 xattr `user.gluesys.csi.root-owner` 에 남긴다(`pending` → `done`). 한 노드에서 chown·chmod 가
  중간에 실패하면 `pending` 이 남아, 그 볼륨을 붙이는 다음 스테이지(어느 노드든)가 마저 끝낸다. `done` 인 루트는 다시 건드리지
  않으므로 사용자가 나중에 바꾼 권한(sticky bit 등)이 유지된다. 표시가 없는데 이미 소유자가 있는 루트(이 기능 전의 볼륨)도
  그대로 둔다.
- `rootOwnerFromPVC: "true"` 면 PVC 주석 `csi.daos.gluesys.com/root-uid`·`root-gid`·`root-mode` 가 StorageClass 값보다 우선한다
  (사용자마다 UID 가 다른 공용 StorageClass). csi-provisioner `--extra-create-metadata` 가 필요하다(배포본에 켜져 있다).
  이 스위치가 없으면 주석은 읽지도 않는다.
- 소유자를 바꾸려면 dfuse 가 `--multi-user` 로 떠야 한다(노드 플러그인 `--dfuse-args=--multi-user`). 그렇지 않으면 스테이지가
  그 이유와 함께 실패한다. `--multi-user` 는 계정 UID 파드가 dfuse 마운트에 접근하는 데에도 필요하다.
- 소유자와 권한 검사는 **숫자 UID·GID** 로만 한다(dfuse 가 항목마다 숫자로 저장하고 커널이 호출 프로세스의 숫자 ID 로 검사, NFS
  AUTH_SYS 와 같다). 드라이버는 이름을 풀지 않으므로 LDAP·SSSD 연동이 필요 없다. 대신 노드 간에 공유하는 PVC(RWX)는 **같은 사용자가
  어느 노드에서든 같은 숫자 UID·GID 로 돌아야** 한다(파드 `runAsUser`·`runAsGroup`, 보조 그룹은 `supplementalGroups`·`fsGroup`).
  계정 이름과 UID 의 대응은 클러스터 계정 체계의 몫이다. 사용자 파드가 dfuse 를 거치지 않고 DAOS 에 직접 붙는 경우(libdfs·인터셉션)는
  daos_agent 가 UID 를 ACL 이름으로 풀어야 하므로 agent `credential_config.client_user_map` 이 필요하다(daos-operator#40).

## dfuse 가 죽었을 때 (ADR-csi-002 4절)
- 노드 플러그인이 10초마다 게시된 target 경로를 본다. target 이 ENOTCONN 이면 dfuse 가 죽은 것이다.
  - 마운트 파드에 Event 를 남긴다(`kubectl get events -n <csi 네임스페이스>`). 사유는 `MountLost`·`Remounted`·`RemountFailed` 다.
    같은 문제에는 한 번만 남긴다. process 모드에는 마운트 파드가 없어 플러그인 로그에만 남는다.
  - 앱 파드를 지우지 않는다. 작업을 죽일지는 사용자나 상위 스케줄러가 정한다.
- **StorageClass `remountOnRecover: "true"`** 면 dfuse 가 다시 뜬 뒤 그 볼륨의 target 경로마다 새 마운트를 다시 bind 한다.
  - 앱 컨테이너의 volumeMount 에 **`mountPropagation: HostToContainer`** 가 있어야 컨테이너 안의 경로가 돌아온다. 없으면 파드를 다시 만들어야 한다.
    daos-operator 차트의 `csi.mountPropagationWebhook.enabled` 를 켜면 operator 웹훅이 파드 생성 때 이 볼륨들의 volumeMount 에 넣어 준다
    (이미 `mountPropagation` 을 정한 마운트는 그대로, 파드 애노테이션 `daos.gluesys.com/mount-propagation: "off"` 면 건드리지 않음).
  - **죽기 전에 열려 있던 파일(fd)은 돌아오지 않는다.** 새로 연 파일부터 정상이다.
  - pod 모드는 마운트 파드가 dfuse 를 그 자리에서 다시 띄운다. process 모드는 플러그인이 dfuse 를 다시 띄운다.
  - 한 노드에서 같은 볼륨을 **읽기 전용 파드와 쓰기 파드가 같은 마운트로** 쓰면 다시 bind 하지 않고 `RemountRefused` 를 남긴다.
    한 마운트의 bind 들은 서로 전파되므로(같은 peer group), 한 번의 마운트로는 두 쪽에 맞출 수 없다.
    서로 다른 peer group 이면 그룹마다 따로 다시 bind 한다. 그룹은 `/proc/self/mountinfo` 의 `shared:N` 으로 가린다. 한 그룹에 올린 마운트는 그 아래 slave 그룹(`master:N`)까지 내려가므로, 닿는 범위에 반대 모드 target 이 있을 때만 거부한다. 전파는 위(master)로나 형제 slave 그룹으로는 가지 않는다. 알 수 없으면 볼륨 전체를 한 그룹으로 본다.
  - 마운트 파드가 사라졌으면(drain, 수동 삭제) 주기 복구도, 플러그인 재시작 때의 복구도 다시 만들지 않는다.

## dfuse 가 살아 있지만 응답하지 않을 때
- dfuse 가 죽지 않고 멈출 수 있다. 예를 들어 풀 서비스가 정족수를 잃었거나, 링크가 끊긴 사이 dfuse 의 fabric 연결이 망가진 경우다.
  이때 마운트는 ENOTCONN 이 아니라 응답 없이 멈춘다. DAOS 가 돌아온 뒤에도 dfuse 가 스스로 풀리지 않을 수 있다.
- 노드 플러그인의 stat 은 10초에서 끊는다. 멈춘 마운트 하나가 그 노드의 repair 전체나 같은 볼륨의 publish·unpublish 를 붙잡지 않는다.
  - 마운트 파드에 `MountHung` Event 를 한 번 남기고, `NodeGetVolumeHealth` 는 `INACCESSIBLE`·`MountHung` 을 보고한다.
- 마운트 파드는 30초마다 마운트를 stat 한다. stat 이 20초 안에 끝나지 않는 상태가 `--mount-hung-restart`(기본 5분, 차트 `csi.mountPod.hungRestart`) 동안 이어지면 dfuse 를 강제 종료한다.
  - 그러면 스크립트가 dfuse 를 다시 띄운다. 그 뒤는 위 "dfuse 가 죽었을 때"와 같다. `remountOnRecover` 볼륨은 다시 bind 되고, 아니면 `MountLost` 가 남는다.
  - `0` 이면 강제 종료하지 않는다. 바로 실패하는 stat(아직 마운트 전, 죽은 마운트)은 멈춤으로 세지 않는다.
  - DAOS 가 계속 내려가 있으면 새 dfuse 도 붙지 못하고 다시 시도한다. DAOS 가 돌아오면 그다음 dfuse 가 붙는다.
  - 이 설정은 마운트 파드를 만들 때 들어간다. 플러그인을 올리기 전에 만든 마운트 파드는 볼륨을 다시 stage 할 때까지 감시 루프가 없다.
    그런 파드에서는 `MountHung` 이벤트가 그 사실을 알리고 손으로 하는 방법을 안내한다(`kubectl exec <마운트 파드> -- pkill -KILL dfuse`; 파드가 새 dfuse 를 띄운다).
- unpublish·unstage 는 멈춘 마운트도 그대로 unmount 한다.
    이 노드에 배정된 파드가 볼륨을 요청할 때(NodeStage, 또는 staged 상태에서의 NodePublish) 만든다.
  - 기본값은 꺼짐이다. 정적 PV 는 `volumeAttributes.remountOnRecover: "true"` 로 켠다.
- dfuse 가 비정상 종료(`kill -9`, 종료 유예 초과)하면 컨테이너 핸들이 열린 채 남는다. 그 볼륨을 지우면 operator 가
  `DER_BUSY` 로 계속 재시도한다. 쓰는 파드가 없는지 확인한 뒤 `dmg pool evict <pool>` 로 그 풀의 핸들을 모두 닫으면 파기가 진행된다.

## 노드 drain 과 마운트 파드 (ADR-csi-002 5절)
- 마운트 파드에는 preStop 훅이 있다. 이 노드의 파드가 그 마운트를 bind 하고 있는 동안 기다린 뒤 종료한다.
  `kubectl drain` 이 앱 파드와 마운트 파드를 함께 퇴출해도, 종료 중인 앱의 I/O 가 마운트를 잃지 않는다.
  - 확인 방법: 마운트 파드가 kubelet 디렉터리(`--kubelet-dir`)를 읽기 전용·HostToContainer 로 보고, mountinfo 에서 같은 장치 번호의
    `<kubelet>/pods/` 아래 마운트를 찾는다.
  - 상한은 `--mount-drain-wait`(기본 5분)다. 파드의 종료 유예는 그 값에 30초를 더한다. 상한을 넘기면 기다리지 않고 종료한다
    (DaemonSet 앱처럼 drain 이 퇴출하지 않는 파드가 볼륨을 쓰는 경우).
  - 정상 unstage 에서는 bind 가 이미 없으므로 바로 끝난다.
- 이 버전 이전에 만든 마운트 파드에는 훅이 없다. 그 볼륨이 unstage 된 뒤 새로 stage 될 때 훅이 있는 파드로 바뀐다.
  그 전까지는 ADR-csi-002 5절의 3단계 drain 절차를 쓴다.
- **클러스터 오토스케일러.** 마운트 파드는 소유자가 Node 이고 hostPath 를 써서, 그대로 두면 오토스케일러가 옮길 수 없는 파드로 보고
  DAOS 볼륨이 붙은 노드를 축소하지 않는다. 그래서 마운트 파드에 `cluster-autoscaler.kubernetes.io/safe-to-evict: "true"` 를 단다
  (`--mount-safe-to-evict`, 기본 켬). 마운트는 그것을 쓰는 앱 파드를 따라가므로, 노드 축소 여부는 앱 파드만으로 정해진다.
  - 축소할 때 오토스케일러는 앱 파드와 마운트 파드를 함께 퇴출한다. 위 preStop 이 앱이 끝날 때까지 마운트를 지킨다.
  - 오토스케일러는 파드마다 종료 유예를 `--max-graceful-termination-sec`(기본 600초)로 자른다. `--mount-drain-wait` 를 570초보다 길게 두면
    축소 때 그만큼 기다리지 못한다(시작 로그에 경고).
  - PDB 때문에 앱 파드가 퇴출되지 못하면 마운트 파드는 `--mount-drain-wait` 뒤 종료한다. `kubectl drain` 과 같은 성질이다.
  - `--mount-safe-to-evict=false` 면 표식을 달지 않는다(DAOS 볼륨이 붙은 노드는 축소하지 않음). 재시작한 플러그인은 떠 있는 마운트 파드의
    표식을 설정에 맞게 고친다(파드는 교체하지 않음). 고치지 못하면 시작 복구와 별도로 백그라운드에서 재시도한다(API 서버가 느려도 CSI 요청 처리를 막지 않음).
  - preStop 대기가 없는 이전 버전의 마운트 파드에는 표식을 달지 않는다. 그 노드는 볼륨이 다시 stage 될 때까지 축소되지 않는다.

## 노드 수용량과 우선순위 (ADR-csi-002 미결 4·5)
- **노드당 볼륨 수.** pod 모드에서는 노드의 볼륨 하나가 그 노드의 파드 하나다. 마운트 파드는 `spec.nodeName` 으로 고정돼 스케줄러를
  거치지 않으므로, 노드의 `maxPods`(기본 110)나 할당 가능 메모리(마운트 파드 하나 256 MiB 기본)를 넘기면 kubelet 이 거부하고
  그 볼륨의 stage 가 실패한다. stage 오류에 kubelet 의 사유가 나오고, 거부된 마운트 파드는 그 자리에서 지운다.
  - 마운트 파드는 `system-node-critical` 이라 kubelet 이 바로 거부하지 않고 **자리를 만들려고 그 노드의 덜 중요한 파드를 축출한다.**
    축출할 파드가 없으면 `UnexpectedAdmissionError`(`no set of running pods found to reclaim resources`)로 거부한다(레인 B, 1.31).
    메모리 requests 를 둔 앱 파드가 있는 노드에서는 볼륨을 하나 더 붙이려다 다른 앱이 축출될 수 있다. 아래 상한을 두는 이유다.
  - `--max-volumes-per-node=N` 을 주면 `NodeGetInfo` 로 알린다. 스케줄러는 그 노드에 이 드라이버의 볼륨이 N 개를 넘게 붙을 파드를
    배치하지 않는다(CSINode allocatable, 파드는 Pending `exceed max volume count`). attach 가 없는 드라이버에도 적용된다(레인 B 확인).
    0 은 제한 없음이다. 값을 바꾸면 노드 플러그인이 재시작해 다시 등록할 때 반영된다(떠 있는 마운트 파드는 그대로).
  - N 은 다음 셋 중 가장 작은 값 이하로 잡는다. 마운트 파드 하나는 메모리 256 MiB(기본, `--mount-memory`)와 CPU 100m 을 요청한다.
    - `maxPods` − 그 노드에서 도는 다른 파드 수(앱 파드 포함)
    - (할당 가능 메모리 − 다른 파드들의 메모리 requests) ÷ 마운트 파드 메모리
    - (할당 가능 CPU − 다른 파드들의 CPU requests) ÷ 100m
  - 계산이 0 이하로 나오면 그 노드에는 볼륨을 붙일 여유가 없다는 뜻이다. 플래그의 0 은 "제한 없음"이므로 0 을 그대로 주면 안 된다
    노드에서 DAOS 볼륨을 받지 않게 하려면 DAOS PVC 를 쓰는 파드에 노드 플러그인이 도는 노드의 레이블로 필수 node affinity
    (또는 nodeSelector)를 준다. 노드 플러그인을 빼는 것만으로는 막히지 않는다. 그 노드의 CSINode 에 이 드라이버가 없으면 스케줄러는
    상한 없이 파드를 배치하고, 파드는 그 노드에서 볼륨을 마운트하지 못한 채 ContainerCreating 에 머문다.
- **`system-node-critical`.** 노드 플러그인과 마운트 파드는 이 우선순위로 뜬다. 일부 클러스터(GKE 등)는 API 서버의
  `limitedResources` 설정으로 critical 우선순위를 그 이름을 담은 ResourceQuota 가 있는 네임스페이스에서만 허용하고, 다른 곳에서는
  `insufficient quota to match these scopes` 로 거부한다. 마운트 파드 생성이 이렇게 거부되면 stage 오류가 쿼터를 안내한다.
  daos-operator 차트는 기본으로 그 쿼터(`criticalPodQuota`)를 만든다. 직접 배포하면 CSI 네임스페이스에 다음을 둔다.

  ```yaml
  apiVersion: v1
  kind: ResourceQuota
  metadata: {name: daos-critical-pods}
  spec:
    hard: {pods: "1000000"}
    scopeSelector:
      matchExpressions:
        - {scopeName: PriorityClass, operator: In, values: [system-node-critical, system-cluster-critical]}
  ```

## 클라이언트 주소 고정 (`--fabric-subnet`)
- **문제.** agent 는 클라이언트에게 인터페이스 **이름**(ens19, ib0)을 알려 주고, mercury 는 그 인터페이스의 **첫 IPv4 주소**를 자기 주소로
  서버에 알린다. 같은 패브릭의 다른 대역에 닿으려고 인터페이스에 별칭 주소를 붙이면, 서버가 답할 수 없는 주소를 알릴 수 있다.
  이때 관리 경로(`dmg`)는 되는데 볼륨 마운트와 `daos` 명령은 `DER_TIMEDOUT` 으로 실패한다(2026-11-29, 레인 B 재현 12-03).
- **동작.** `--fabric-subnet=<CIDR>` 을 주면 노드 플러그인이 시작할 때 그 대역에 있는 이 노드의 주소 하나를 찾는다.
  그 주소를 `D_INTERFACE`, 인터페이스(tcp) 또는 그 RDMA 장치(verbs, `/sys/class/net/<if>/device/infiniband`)를 `D_DOMAIN` 으로
  dfuse(process 모드)와 마운트 파드(pod 모드) 환경에 넣는다. 이름 대신 주소를 받으면 mercury 는 그 주소를 쓴다.
  - agent 는 클라이언트가 요청한 `D_INTERFACE`·`D_DOMAIN` 을 검증하지 못해도 그대로 돌려준다. 그래서 agent 설정은 바꾸지 않는다.
    agent 설정 `fabric_ifaces` 에 주소를 넣는 방법은 agent 가 인터페이스 이름 검사로 거부한다(2.8, 레인 B 확인).
  - `--fabric-provider` 는 시스템의 provider(`ofi+tcp`, `ofi+verbs;ofi_rxm`)이며, `--fabric-domain` 을 주지 않으면 필수다(없으면 시작하지 않음). verbs 에서 RDMA 장치를 못 찾으면 `--fabric-domain` 으로 준다.
  - 대역 안에 이 노드의 주소가 없거나 둘 이상이면 플러그인이 시작하지 않는다(그 노드에서 시간 초과하는 볼륨을 만드는 대신).
  - 값을 바꾸면 새로 뜨는 마운트 파드부터 적용된다. 떠 있는 마운트 파드는 그대로다.
- daos-operator 차트에서는 `system.spec.client.fabricSubnet`(차트가 만드는 시스템) 또는 `csi.fabricSubnet` 으로 켠다.

## agent 소켓 볼륨 (`type: agent-socket`)
libdaos·libdfs 를 직접 쓰는 응용(lmcache-daos 등)은 dfuse 마운트가 아니라 **노드 agent 소켓**만 있으면 된다.
hostPath 를 못 쓰는 환경(Run:ai 데이터 소스, Pod Security baseline)에서도 붙일 수 있게, 소켓 디렉터리를 PVC 로 준다.
```yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: daos-agent}
provisioner: daos.csi.gluesys.com
parameters: {type: agent-socket}   # 다른 파라미터는 받지 않는다
```
- 컨트롤러는 아무것도 만들지 않는다(DaosContainer 없음, 삭제·확장은 할 일 없음, 스냅샷 거부). 볼륨 ID 는 `agent-socket:<PV 이름>`.
- 노드 플러그인이 `--agent-socket-dir`(플러그인 안에서 보이는 노드 agent 소켓 디렉터리)을 대상 경로에 **읽기 전용 bind** 한다.
  소켓 접속은 파일 시스템 쓰기가 아니라 읽기 전용으로도 된다. 파일이 아니라 디렉터리를 묶으므로 agent 가 재시작해 소켓을 다시 만들어도 보인다.
  `--agent-socket-dir` 없이 뜬 플러그인, 소켓이 없는 노드에서는 마운트가 분명한 오류로 실패한다. 볼륨 상태(`NodeGetVolumeHealth`)도 소켓이 없으면 INACCESSIBLE.
- 파드는 볼륨을 `/var/run/daos_agent` 에 마운트하거나 `DAOS_AGENT_DRPC_DIR` 을 마운트 경로로 준다(PVC 는 환경변수를 못 넣는다).
- 파드의 PVC 볼륨에 **`readOnly: true`** 를 준다(`volumes[].persistentVolumeClaim.readOnly`).
  SELinux 가 켜진 노드에서 kubelet 은 읽기 전용으로 표시되지 않은 볼륨을 런타임에 relabel 시키는데, 이 볼륨은 읽기 전용 bind 라
  실패하고(`relabel failed ...: read-only file system`) 컨테이너가 만들어지지 않는다. relabel 을 하지 않으므로 소켓은 노드의 라벨 그대로다:
  SELinux 가 enforcing 이면 hostPath 로 받을 때와 같이 정책이 접근을 허용해야 한다.
  ```yaml
  volumes:
    - name: agent
      persistentVolumeClaim: {claimName: daos-agent, readOnly: true}
  ```
- **소켓만 준다.** 엔진에 닿는 망은 따로다: agent 와 hostNetwork 가 같아야 하고(agent 가 자기 네임스페이스의 인터페이스 이름을 넘긴다),
  공급자가 tcp 가 아니면 RDMA 장치도 있어야 한다. agent DaemonSet 이 도는 노드에만 소켓이 있으니 파드 배치도 맞춘다.
- 사실상 노드 디렉터리를 내주는 것인데 PVC 라서 Pod Security 의 hostPath 제한을 받지 않는다. 이 StorageClass 를 쓸 수 있는 네임스페이스는
  관리자가 정한다(ResourceQuota `<class>.storageclass.storage.k8s.io/persistentvolumeclaims` 등).
- daos-operator 차트는 `csi.agentSocketVolume` 으로 켠다(노드 플러그인 hostPath·플래그·StorageClass).
- 노드 agent 의 텔레메트리(`spec.clientAgent.telemetry`)를 켰으면 소켓을 받는 파드에 `D_CLIENT_METRICS_REGISTER=0` 을 준다. agent 와 IPC
  이름공간이 달라, 없으면 DAOS 프로세스마다 공유 메모리 조각이 남고 agent 가 지우지 못한다(마운트 파드에는 드라이버가 넣는다).

## 알려진 제한 (Phase 2)
- 노드 플러그인 재시작·업그레이드 중 그 노드의 DAOS PV I/O 가 끊긴다(FUSE). 상태 파일로 드라이버 쪽 dfuse 마운트는 다시 띄우지만,
  **이미 실행 중인 파드 안의 마운트는 돌아오지 않는다**(파드에 묶인 bind 가 죽은 FUSE 를 가리킨다). 그 노드의 DAOS PV 파드를 다시
  만들어야 한다. 계획된 업그레이드는 DaemonSet `OnDelete` 로 노드마다 파드를 비운 뒤 노드 플러그인을 지운다.
  **`--mount-mode=pod`(ADR-csi-002) 를 쓰면 이 제한이 없다.** 볼륨마다 마운트 파드(`daos-mnt-*`)가 dfuse 를 돌리므로,
  노드 플러그인이 재시작·업그레이드돼도 마운트와 열린 파일이 그대로다. 노드 agent(DaosSystem `spec.clientAgent`) 가 필요하다
  (`--mount-agent-dir`). 마운트 파드 자체(dfuse·DAOS 클라이언트)의 교체는 여전히 그 노드를 비워야 한다.
  모드를 바꾸는 첫 교체도 한 번은 노드를 비워야 한다(process 모드의 dfuse 는 플러그인과 함께 끝난다).
- 상류 DAOS 2.8 에서는 용량이 컨테이너가 아니라 풀에서 강제된다(확장판은 `spaceLimit`). `CreateVolume` 은 풀 free 보다 큰 요청만 거부한다.
- 노드 플러그인은 hostNetwork·privileged·`/dev` 마운트(fabric, FUSE). RDMA 디바이스 플러그인 전환은 operator 와 함께.
