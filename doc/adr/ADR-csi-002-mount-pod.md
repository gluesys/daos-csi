<!-- SPDX-License-Identifier: Apache-2.0 -->
<!-- Copyright 2026 Gluesys Co., Ltd. -->

# ADR-csi-002: 볼륨별 마운트 파드 — dfuse 수명을 노드 플러그인에서 떼어 낸다

- 상태: **승인** (2026-11-27, kpkim). 1단계 구현은 daos-csi !10, 차트는 daos-operator !133 (부록 B)
- 날짜: 2026-11-27
- 대체 대상: ADR-csi-001 의 "볼륨당 dfuse 를 노드 플러그인의 자식 프로세스로" 부분(나머지는 유지)
- 결정자:

## 배경

ADR-csi-001 은 노드 플러그인 안에서 볼륨마다 dfuse 를 자식 프로세스로 띄우고, 재시작하면 상태 파일로 다시 띄우기로 했다.
마운트 파드 방식(후보 3)은 "옳은 방향이지만 Phase 2 종료 기준에 과하다"며 후보로 남겼다.

그 결과 노드 플러그인이 재시작되면 다음 일이 일어난다.

1. 노드 플러그인 컨테이너가 끝나면서 자식 dfuse 가 모두 죽는다. FUSE 마운트는 데몬이 사라지면 되살릴 수 없다(`ENOTCONN`).
2. 새 플러그인이 상태 파일로 드라이버 경로(`/var/lib/daos-csi/mounts/<volume>`)에 dfuse 를 새로 띄운다. **새 파드는 정상이다.**
3. **이미 실행 중인 파드는 끊긴 채로 남는다.** 파드의 target 경로 bind 는 경로가 아니라 옛 FUSE 마운트 자체를 가리킨다.
   kubelet 은 실행 중인 파드에 `NodePublishVolume` 을 다시 부르지 않는다. 다시 bind 하더라도 컨테이너의 마운트 전파가
   기본값(private)이라 안으로 들어가지 않는다.
4. 그 노드에서 DAOS PV 를 쓰는 파드를 모두 다시 만들어야 한다.

지금의 운영 대책은 `csi.nodeUpdateStrategy: OnDelete` 로 두고, 노드를 비운 뒤 플러그인을 교체하는 것이다(README "알려진 제한").
이 대책은 **계획된 업그레이드만** 막는다. 예기치 않은 재시작(OOM, 노드 압박 퇴출, 사이드카 재시작에 휘말림, 버그)은 막지 못한다.

**이 결정을 지금 다시 여는 이유.** HPC 센터의 사전 시험(2026-11)이 이 항목을 요구사항으로 짚었다.
그 환경의 사용자 파드는 계정 UID 로 오래 도는 HPC 작업이다. 플러그인이 한 번 재시작하면 그 노드의 작업이 모두 실패하고,
사용자는 원인을 알기 어렵다. 같은 문제는 FUSE 기반 CSI 드라이버가 공통으로 겪었다. 최근 드라이버들은 데몬을 플러그인 밖으로
빼는 구조로 해결했다. JuiceFS 와 Fluid 는 마운트 파드를, Mountpoint for S3 CSI v2 는 Mountpoint Pod 를, GKE gcsfuse 는 앱 파드 사이드카를,
Azure blob-csi 는 호스트의 blobfuse-proxy 를 쓴다.

## 후보

| 후보 | 내용 | 플러그인 재시작 | dfuse 자체 장애 | 비용 |
|---|---|---|---|---|
| A. 현행 유지 | 자식 프로세스 + 상태 파일, OnDelete·drain 운영 | 실행 중인 파드 끊김 | 끊김 | 없음 |
| B. 다시 bind 해서 복구 | A 에 더해, 복구 뒤 target 경로에 새 마운트를 다시 bind. 앱 컨테이너는 `mountPropagation: HostToContainer` 가 필요하다 | 경로는 돌아오지만 **열려 있던 fd 는 계속 실패** | 같음 | 작음 |
| C. 볼륨별 마운트 파드 | dfuse 를 볼륨·노드마다 별도 파드로 실행한다. 플러그인은 그 파드를 만들고 지우기만 한다 | **영향 없음**(fd 유지) | 끊김(B 를 겹치면 경로만 복구) | 중간 |
| D. 호스트 위임(`systemd-run`) | 호스트 systemd 단위로 dfuse 실행 | 영향 없음 | 끊김 | ADR-csi-001 에서 기각했다(호스트에 DAOS 클라이언트가 필요) |
| E. FUSE 세션 인계 | `/dev/fuse` fd 를 새 프로세스에 넘겨 데몬 교체도 무중단으로(JuiceFS smooth upgrade) | 영향 없음 | 영향 없음(교체 시) | 크다. dfuse 가 지원하지 않는다 |

B 만으로는 부족하다. HPC 작업은 파일을 오래 열어 둔다. 경로가 돌아와도 열려 있던 fd 는 옛 FUSE 세션에 묶여 있어 계속 오류를 낸다.
결국 작업이 실패한다.

## 결정

**C 를 채택하고, 마운트 파드 자체의 장애에는 B 를 선택 기능으로 겹친다.** E 는 재검토 조건으로 둔다.

### 1. 마운트 파드의 단위와 수명

- **볼륨 하나, 노드 하나에 마운트 파드 하나.** 수명은 kubelet 의 stage/unstage 와 같다.
  - `NodeStageVolume` 이 마운트 파드를 만들거나 기존 것을 채택하고, 마운트가 보일 때까지 기다린다.
  - `NodeUnstageVolume` 이 마운트 파드를 지운다.
  - kubelet 이 노드당 한 번만 stage 하므로 별도 참조 계수가 필요 없다. 같은 노드의 여러 파드는 지금처럼 같은 마운트를 bind 해서 나눠 쓴다.
- 파드는 `spec.nodeName` 으로 노드에 고정한다. 스케줄러를 거치지 않아 기동이 빠르고, 자원 부족으로 다른 노드에 뜰 일이 없다.
- 이름은 `daos-mnt-<노드 해시>-<볼륨 해시>` 로, 네임스페이스는 CSI 와 같은 곳으로 한다.
  레이블에는 `csi.daos.gluesys.com/volume`, `csi.daos.gluesys.com/node`, `app.kubernetes.io/managed-by=daos-csi` 를 단다.
- **볼륨 상태는 마운트 파드가 들고 있다.** 레이블과 애노테이션에 pool·container·snapEpoch·마운트 경로를 적는다.
  플러그인이 기동하면 자기 노드의 마운트 파드 목록을 읽어 채택한다. 상태 파일은 전환 기간에만 읽는다(6절).

### 2. 마운트 파드 스펙

- 컨테이너 하나만 둔다. `dfuse --foreground --pool --container --mountpoint /var/lib/daos-csi/mounts/<volume>`.
  `--multi-user`·`--snap-epoch`·`csi.dfuseArgs` 는 지금처럼 전달한다.
- 이미지는 DAOS client 이미지(`daos-client`)를 쓴다. 노드 플러그인 이미지를 쓰지 않으므로, **플러그인을 업그레이드해도 마운트 파드 이미지는 바뀌지 않는다.**
- 마운트 경로 `/var/lib/daos-csi` 는 hostPath 에 `mountPropagation: Bidirectional` 로 건다. 파드 안에서 만든 FUSE 마운트가 호스트와
  노드 플러그인에 보여야, 플러그인이 지금처럼 target 경로로 bind 할 수 있기 때문이다. 그래서 privileged 가 필요하다
  (Bidirectional 의 조건이다. `/dev/fuse` 도 쓴다).
- `hostNetwork: true` 로 둔다. DAOS 클라이언트 제약이다(daos-operator ADR-002, 여정 문서 §5.8-2).
- **agent 소켓은 노드 단위 agent 를 쓴다.** 지금 노드 플러그인 파드의 agent 사이드카는 소켓을 emptyDir 에 두므로, 플러그인과 함께 사라진다.
  마운트 파드는 DaosSystem `spec.clientAgent` 가 띄우는 노드 agent DaemonSet 의 hostPath 소켓을 마운트한다.
  그래서 **마운트 파드 모드는 `spec.clientAgent` 를 전제로 한다.** 차트가 둘을 함께 켜고, 빠지면 설치 단계에서 실패시킨다.
  - 실측(부록 A-1): 떠 있는 dfuse 는 agent 가 5분 꺼져 있어도 영향이 없다. agent 는 **dfuse 를 띄울 때만** 필요하다.
  - 그래서 마운트 파드는 dfuse 를 띄우기 전에 소켓에 **실제로 접속되는지** 기다린다. agent 가 내려가도 hostPath 에 소켓 파일이 남으므로
    파일이 있는지만 보면 안 된다(접속 거부 `ECONNREFUSED`). 지금 노드 플러그인의 `waitForAgentSocket` 과 같은 역할이다.
- **자원과 우선순위.** 마운트 파드가 죽는 것은 곧 그 볼륨의 장애다.
  - requests 와 limits 를 같게 둬서 Guaranteed QoS 로 만든다. 값은 차트 기본값으로 두고 StorageClass 파라미터로 덮을 수 있게 한다.
  - `priorityClassName: system-node-critical` 을 준다.
  - 메모리 기본값은 실측(부록 A-2)으로 정한다. **dfuse 메모리는 이벤트 큐 수(`--eq-count`)에 비례하고 스레드 수와는 거의 무관하다.**
    기본값(큐 1개)에서는 볼륨당 RSS 가 약 100~160 MiB 였다. 그래서 기본 requests=limits 는 256 MiB 로 둔다.
    `csi.dfuseArgs` 에 `--eq-count` 를 주면 큐 하나당 약 30~40 MiB 를 더한다(ofi+tcp 실측, verbs 는 미측정).
    플러그인이 dfuse 인자에서 큐 수를 읽어 기본값을 계산한다.
- `restartPolicy: Always` 로 둔다. dfuse 가 죽으면 kubelet 이 다시 띄우고, 그 사이 마운트는 B 의 범위로 넘어간다(4절).
- `terminationGracePeriodSeconds` 를 넉넉히 두고 preStop 훅을 단다. 이 노드에서 이 마운트를 bind 한 target 이 남아 있으면 기다린다
  (5절, drain).

### 3. 노드 플러그인의 역할 변화

- dfuse 를 직접 실행하지 않는다. 마운트 파드를 만들고, 기다리고, 채택하고, 지운다.
  루트 소유자 적용(`applyRootOwner`), target bind, `NodeGetVolumeStats` 는 지금처럼 플러그인이 맡는다. 마운트가 호스트에 보이기 때문이다.
- RBAC: 노드 플러그인 서비스 계정에 **자기 네임스페이스의** pods `create/get/list/watch/delete` 를 준다(Role, ClusterRole 아님).
  privileged 파드를 만들 수 있는 권한이므로 범위를 좁게 둔다.
  - 파드 스펙은 코드에서만 만든다. 사용자 입력은 정해진 값(자원, dfuse 인자 허용 목록)으로만 받는다.
  - 네임스페이스의 PodSecurity 는 지금도 privileged 다(노드 플러그인 자체가 privileged).
- 플러그인이 기동하면 조정 루프를 돈다.
  - 자기 노드의 마운트 파드와 kubelet 의 staged 볼륨을 대조한다.
  - stage 기록이 없고 bind 도 없는 마운트 파드는 고아이므로 지운다.
  - 마운트 파드가 없는데 bind 가 남은 볼륨은 이상 상태로 보고한다(4절).

### 4. 마운트 파드가 죽었을 때 (B 를 겹친다)

마운트 파드로 옮겨도 dfuse 자체가 죽는 경우는 남는다. 그때의 동작을 정해 둔다.

- **감지.** 마운트 파드가 Ready 가 아니거나 마운트가 `ENOTCONN` 을 내면 다음을 한다.
  - `NodeGetVolumeStats` 의 `VolumeCondition` 을 abnormal 로 보고한다(CSI volume health).
  - PVC 와 영향받은 파드에 Event 를 남긴다.
- **복구(선택 기능, StorageClass `remountOnRecover: "true"`).** 마운트 파드가 다시 마운트하면, 플러그인이 그 볼륨의 target 경로마다 새 마운트를 다시 bind 한다.
  - 앱 컨테이너에 `mountPropagation: HostToContainer` 가 있으면 경로가 돌아온다.
  - 열려 있던 fd 는 돌아오지 않는다. 문서에 그렇게 적는다.
  - 사용자 파드에 HostToContainer 를 넣는 일은 사용자 몫이다. daos-operator 의 인터셉션 웹훅처럼 주입하는 방법은 후속으로 검토한다.
- **자동으로 앱 파드를 지우지 않는다.** 작업을 죽일지는 사용자나 상위 스케줄러가 판단한다. 데이터 파기와 같은 계열의 "사람 판단" 원칙이다.

### 5. 업그레이드·drain·재부팅

- **노드 플러그인 업그레이드는 마운트 파드로 stage 된 볼륨에 대해서만 무중단이다.** 이 ADR 의 목적이다.
  노드의 모든 DAOS 볼륨이 마운트 파드로 stage 된 뒤에는 `RollingUpdate` 가 다시 기본값이 될 수 있다.
  `process` 로 stage 된 볼륨이 남은 노드는 6절의 전환 절차를 따른다. `OnDelete` 는 선택지로 남긴다.
- **마운트 파드(dfuse·DAOS 클라이언트) 업그레이드는 무중단이 아니다.**
  - 이미 떠 있는 마운트 파드는 볼륨이 unstage 될 때까지 옛 이미지로 남는다. 새로 stage 되는 볼륨만 새 이미지를 쓴다.
  - 노드 전체를 새 클라이언트로 바꾸려면 지금처럼 drain 한다. 이 버전 혼재를 문서와 상태값(마운트 파드 이미지 태그)으로 드러낸다.
- **drain.** CSI 플러그인이 직접 만드는 파드에는 워크로드 컨트롤러가 없고, `kubectl drain` 은 컨트롤러 없는 파드를
  `--force` 없이는 퇴출하지 않는다. 그래서 **마운트 파드의 컨트롤러(ownerReference, `controller: true`)를 그 Node 로 둔다.**
  - drain 은 마운트 파드를 퇴출 대상으로 다루고, Node 를 삭제하면 GC 가 그 노드의 마운트 파드를 함께 지운다.
  - Node 를 찾지 못하면 마운트 파드를 만들지 않는다. 소유자 없는 파드는 나중에 drain 을 막기 때문이다.
  - drain 은 앱 파드와 마운트 파드를 동시에 퇴출하므로, 마운트 파드가 먼저 내려가면 종료 중인 앱의 I/O 가 실패할 수 있다.
    preStop 훅이 이 노드의 target bind 가 없어질 때까지 기다리게 할 것이다(상한은 grace period, 다음 단계).
  - 마운트 파드에는 daos-csi 만 다는 표식 `csi.daos.gluesys.com/mount-pod=true` 를 단다. 일반 레이블(`app.kubernetes.io/component`)은
    앱 파드도 쓸 수 있어서 마운트 파드를 가려내는 기준으로 쓰지 않는다.
  - **preStop 이 들어가기 전의 운영 절차:** 앱 파드를 먼저 비우고 남은 마운트 파드를 비운다.
    1. `kubectl drain <node> --ignore-daemonsets --pod-selector='!csi.daos.gluesys.com/mount-pod'` 로 마운트 파드가 아닌 파드를 모두 내보낸다.
       앱 파드의 종료가 끝나면 kubelet 이 unstage 하면서 마운트 파드도 지워진다.
    2. 이 노드에 마운트 파드가 남지 않았는지 확인한다
       (`kubectl get pod -A -l csi.daos.gluesys.com/mount-pod=true --field-selector spec.nodeName=<node>`).
       남아 있으면 앱의 종료나 unstage 가 끝나지 않은 것이므로 기다린다.
    3. 그다음 `kubectl drain <node> --ignore-daemonsets` 로 남은 것을 정리한다.
- **노드 재부팅.** 마운트 파드도 사라진다. kubelet 이 앱 파드를 다시 만들면서 stage 를 부르므로 새 마운트 파드가 뜬다.
  고아 정리는 3절의 조정 루프가 맡는다.

### 6. 전환

- 차트 값 `csi.mountMode: process | pod` 를 둔다. 첫 릴리스의 기본값은 `process`(현행)다. 실장비 검증을 마친 다음 릴리스에서 `pod` 로 바꾼다.
- **`process` → `pod` 전환은 무중단이 아니다.** `process` 모드의 dfuse 는 옛 노드 플러그인의 자식이라, 플러그인을 교체하는 순간
  함께 끝난다. 새 플러그인이 그 볼륨을 마운트 파드로 다시 띄워도, 실행 중인 앱의 bind 와 열린 fd 는 옛 FUSE 세션에 묶여 있어 돌아오지 않는다.
  그래서 전환은 지금의 `OnDelete`·drain 절차로 노드마다 한 번 한다.
  1. 차트를 `mountMode: pod` 로 올리되 `nodeUpdateStrategy: OnDelete` 로 둔다.
  2. 노드마다 DAOS 볼륨을 쓰는 앱 파드를 비우고(unstage), 그 노드의 플러그인 파드를 지운다.
  3. 앱 파드가 돌아오면 새 stage 는 마운트 파드를 쓴다.
  모든 노드를 마친 뒤 `RollingUpdate` 로 돌려도 된다. 1단계 구현은 두 방식이 한 플러그인 안에 섞인 상태를 다루지 않는다.
  남은 `process` 상태 파일은 새 플러그인이 마운트 파드로 복구하고, 그 뒤 unstage 에서 정리한다.
- 처음 설치하는 곳은 처음부터 `pod` 로 시작할 수 있다.

## 근거

- **목표는 "플러그인 재시작이 실행 중인 작업을 죽이지 않는다"이고, C 만이 열려 있던 fd 까지 지킨다.** B 는 경로만 돌아온다.
  D 는 호스트 의존(ADR-csi-001 근거)을 다시 들여온다. E 는 dfuse 가 지원하지 않는다.
- 마운트 파드는 업계에서 검증된 구조다(JuiceFS, Fluid, Mountpoint S3 v2). 운영자가 `kubectl` 로 볼륨별 dfuse 의 로그·자원·상태를 볼 수 있어
  지원 비용도 줄어든다. 지금은 dfuse 로그가 노드 플러그인 로그에 섞여 있다.
- kubelet 의 stage/unstage 가 이미 "노드당 한 번" 계수를 해 주므로, JuiceFS 처럼 참조 계수 애노테이션을 따로 관리할 필요가 없다.
  구현이 그만큼 작다.
- ADR-csi-001 의 나머지 결정은 그대로 유효하다. 드라이버 소유 경로, kubelet staging 경로에 bind 하지 않기, 볼륨 ID 규칙이 그렇다.

## 결과와 트레이드오프

- **기동이 느려진다.** stage 에 파드 생성과 컨테이너 시작이 더해진다. 이미지가 노드에 있으면 수 초로 예상한다(실측 필요).
  이미지 pull 이 처음이면 더 길다. 기존 종료 기준("helm install → 15분 내 PV 마운트", 실측 30초)은 넉넉하다.
- **노드당 파드 수가 볼륨 수만큼 는다.** 노드의 `maxPods`(기본 110)를 함께 쓴다. 노드에 볼륨이 많은 환경(사용자별 PVC)에서는 한도에 닿을 수 있으므로,
  대상 환경의 노드당 동시 볼륨 수를 확인해야 한다.
- **노드 메모리.** 볼륨당 dfuse 하나는 지금 구조에서도 같다. 다만 지금은 그 메모리가 노드 플러그인 하나에 합쳐져 있어 보이지 않을 뿐이다.
  두 수치를 구분해야 한다.
  - **실제 사용량(RSS):** 기본 설정에서 볼륨 50개면 약 5~8 GiB 이다.
  - **스케줄링에 잡히는 요청량:** 마운트 파드 하나에 256 MiB 이므로 50개면 **12.5 GiB** 다. kubelet 은 이 값으로 노드 allocatable 을 계산한다.
    마운트 파드는 `spec.nodeName` 으로 고정되므로, 요청량이 남지 않으면 그 파드는 `OutOfmemory` 로 거부되고 해당 PVC 의 stage 가 실패한다.
  - 배치 예산은 요청량으로 잡아야 한다. `--eq-count` 를 늘리면 두 수치가 모두 커진다. 노드당 볼륨이 많은 환경에서는
  **풀 단위 dfuse**(컨테이너를 지정하지 않고 풀을 마운트해 컨테이너를 하위 디렉터리로 bind)가 대안이다. 볼륨 격리와 볼륨별
  옵션(스냅숏 epoch, dfuse 인자)을 잃으므로 이 ADR 에서는 택하지 않고 재검토 조건에 둔다.
- **자원 회계가 정직해진다.** 지금은 모든 dfuse 의 메모리가 노드 플러그인 limits 하나에 묶여, 볼륨이 늘면 플러그인 전체가 OOM 위험에 놓인다.
  마운트 파드로 나누면 볼륨 하나의 문제가 그 볼륨에 머문다.
- **노드 플러그인 권한이 늘어난다**(자기 네임스페이스의 파드 생성). 3절의 제한으로 줄인다.
- **노드 agent DaemonSet 이 필수가 된다.** 떠 있는 dfuse 는 agent 재시작이나 중단의 영향을 받지 않는다(부록 A-1).
  agent 가 없는 동안에는 **새 볼륨 stage 만** 실패하고, kubelet 의 재시도로 회복된다.
- 상태의 원천이 상태 파일에서 Kubernetes API(마운트 파드)로 옮겨 간다. API 서버가 안 될 때 stage 가 실패한다. 이미 stage 된 마운트에는 영향이 없다.

## 미결 (구현 전에 확인할 것)

1. ~~노드 agent 재시작 시 떠 있는 dfuse 의 동작~~ → 영향 없음(부록 A-1). 남은 것: agent 가 없는 동안 rank 장애나 풀 맵 변경이 겹치는 경우, verbs provider.
2. ~~dfuse 메모리~~ → 큐 1개 기준 볼륨당 100~160 MiB, 큐 하나당 30~40 MiB 추가(부록 A-2). 남은 것: verbs provider 와 큰 노드에서의 기본 스레드 수.
3. ~~preStop 대기로 drain 순서 문제가 실제로 풀리는지~~ → `kubectl drain` 실기 통과(부록 C), 클러스터 오토스케일러는 부록 D(마운트 파드에 safe-to-evict 표식).
4. ~~`system-node-critical` 을 CSI 네임스페이스에서 쓸 수 있는지~~ → 쿼터로 해결(부록 E-1). daos-operator 차트가 critical 우선순위를 담은
   ResourceQuota 를 기본으로 만든다(`criticalPodQuota`). 남은 것: 다른 네임스페이스의 DaosSystem, 실제 GKE 실기.
5. ~~노드당 볼륨 수와 `maxPods`~~ → `--max-volumes-per-node`(차트 `csi.maxVolumesPerNode`)로 스케줄러가 막는다. 노드당 50개 실측(부록 E-2).
   남은 것: 대상 환경 수치(고객 노드의 allocatable·볼륨 수)로 기본값을 정할지.
6. ~~HostToContainer 주입을 operator 웹훅으로 할지~~ → 한다. remountOnRecover 볼륨에만, 차트 `csi.mountPropagationWebhook`(기본 꺼짐, 부록 E-3).

## 검증 계획 (실장비, 레인 B 와 레인 A)

레인 A·레인 B 는 이 프로젝트의 CI 클러스터다(daos-operator `doc/compatibility.md` 상단 표). 레인 B 는 서버 노드 1대와 클라이언트 노드 1대를 쓴다.

| 시험 | 합격 기준 |
|---|---|
| 앱 파드가 계속 쓰는 중에 노드 플러그인 파드 삭제 | 쓰기 오류 0, 열려 있던 fd 로 계속 쓰기, 데이터 해시 일치 |
| `helm upgrade` 로 노드 플러그인 RollingUpdate | 위와 같음 |
| 마운트 파드 강제 종료 | `VolumeCondition` abnormal·Event 보고. `remountOnRecover` 와 HostToContainer 가 있으면 경로 복구, 없으면 문서대로 실패 |
| 노드 drain(마운트 파드가 남은 상태에서 5절 절차) | DAOS PVC 를 쓰는 앱 파드 중 하나에 `app.kubernetes.io/component=mount` 를 단다. 그 파드도 1단계에서 퇴출되고 종료 I/O 오류가 없어야 한다. 2단계에서 마운트 파드 0 을 확인한 뒤 3단계를 시작하고, `--force` 없이 drain 이 끝나야 한다 |
| 노드 재부팅 | 앱 파드 재생성 뒤 새 마운트 파드로 정상, 고아 0 |
| `process` → `pod` 전환(6절 절차) | 앱을 비운 뒤 플러그인 교체, 다시 뜬 앱의 새 stage 가 마운트 파드를 씀, 옛 상태 파일 정리 |
| 이미 `pod` 로 stage 된 볼륨에서 플러그인 RollingUpdate | 열려 있던 fd 로 계속 쓰기, 오류 0(위 두 줄과 같은 기준) |
| 노드당 볼륨 50개 | 노드 allocatable 예산(앱·시스템 파드 요청량 포함)을 기록하고 마운트 파드 50개가 모두 수용되어 stage 성공. stage 시간 분포, 실제 RSS, 파드 수 |

e2e 에는 앞의 두 줄을 회귀 시험으로 넣는다. → daos-operator e2e Tier 1 case 16 으로 넣었다(부록 B-2).

## 재검토 조건

- dfuse 가 FUSE 세션 인계(fd 전달)를 지원할 때. 그러면 마운트 파드 업그레이드까지 무중단이 된다(후보 E).
- DAOS 3.0 에서 클라이언트 구조가 바뀔 때.
- 노드당 볼륨 수 때문에 볼륨별 파드가 맞지 않는 환경이 나올 때(`maxPods` 또는 메모리). 그때는 풀 단위 dfuse 와
  노드당 마운트 파드 하나에 dfuse 여러 개를 두는 방식을 비교한다.

## 참고

- ADR-csi-001(이 저장소), daos-operator ADR-002(hostNetwork), README "알려진 제한"
- JuiceFS CSI: mount pod, smooth upgrade, 마운트 지점 자동 복구(HostToContainer)
- Mountpoint for Amazon S3 CSI Driver v2: Mountpoint Pod

## 부록 A. 사전 실측 (2026-11-27, 레인 B)

**환경.** 레인 B 를 k8s-ready 로 되돌린 뒤 공개 차트 0.3.0 을 새로 설치했다.

- 서버 노드: 1 rank, kdev, `ofi+tcp`
- 클라이언트 노드: 12코어, 24 GiB, Rocky 8.10, CRI-O
- 노드 agent: `spec.clientAgent` 사용
- 이미지: `daos-client:2.8.0-20261124-g47deeeda`

이 ADR 의 구조를 손으로 만들었다.
- **마운트 파드:** privileged, hostNetwork. 노드 agent 소켓을 hostPath 로 받고, `/var/lib/mp-test` 를 Bidirectional 로 걸어 그 아래에 `dfuse --multi-user` 를 띄운다.
- **앱 파드:** 비특권, UID 1001. 같은 hostPath 를 `HostToContainer` 로 받는다.

이 구성에서 앱 파드가 마운트를 보는 것, UID 1001 로 파일을 만들면 소유자가 1001 로 남는 것을 확인했다.

### A-1. 노드 agent 를 재시작하거나 끈 동안 떠 있는 dfuse

앱 파드에서 루프 두 개를 0.5초 간격으로 돌렸다.
- 파일 하나를 계속 열어 둔 채 64 KiB 씩 덧붙이기
- 매번 새 파일을 만들어 4 KiB 를 쓰고 다시 읽기

| 상황 | agent 가 없던 시간 | 결과 |
|---|---|---|
| agent 파드 삭제(DaemonSet 이 재생성) | 약 2초 | 오류 0 |
| `clientAgent.enabled=false` 뒤 다시 켬 | 약 20초 | 오류 0 |
| 같은 조작, 5분 | 300초 | 오류 0(이 구간 루프 작업 약 1,200회) |

- **전체 1,652회 작업에서 오류 0.** 열어 둔 파일의 크기는 성공한 쓰기 814회 × 64 KiB 와 정확히 같았다. dfuse 로그에도 오류가 없다.
- **agent 가 없는 동안 새 dfuse 기동은 바로 실패했다.** `get_attach_info() failed to connect ... daos_agent.sock`, errno 111, 종료 코드 25 다.
  소켓 파일은 hostPath 에 그대로 남아 있었다. agent 가 돌아온 뒤에는 같은 명령이 성공했다.
- **결론:** dfuse 는 기동할 때만 agent 가 필요하다. 마운트 파드가 노드 agent 를 써도 agent 의 재시작이 실행 중인 작업을 끊지 않는다.

### A-2. dfuse 메모리

볼륨 하나를 대상으로 했다. 마운트 파드 cgroup 에는 dfuse 두 개(다른 볼륨 하나 포함)가 들어 있다.
앱의 페이지 캐시는 앱 파드 cgroup 으로 잡혀, 마운트 파드 cgroup 의 cache 는 3 MiB 이하였다.

| 단계(기본 설정, 스레드 14·큐 1) | dfuse RSS(MiB) |
|---|---|
| 마운트 직후 | 97 |
| 4 GiB 순차 쓰기(164 MB/s) 뒤 | 100 |
| 캐시 비운 뒤 4 GiB 순차 읽기(251 MB/s) 뒤 | 102 |
| 4 KiB 파일 1만 개 생성 뒤 | 131 |
| 1만 개 읽기·stat 뒤 | 135 |
| 512 MiB × 8개 동시 쓰기 뒤 | 145 |
| 8개 동시 읽기 뒤 | 156 |

같은 볼륨을 `--thread-count`·`--eq-count` 를 바꿔 다시 마운트하고, 캐시를 비운 뒤 8개 동시 읽기를 했다.

| 설정 | 스레드 | RSS(MiB) |
|---|---|---|
| 기본 | 14 | 111 |
| `--thread-count=48 --eq-count=1` | 50 | 111 |
| `--thread-count=16 --eq-count=8` | 18 | 400 |
| `--thread-count=48 --eq-count=24` | 50 | 766 |

- 메모리는 **이벤트 큐 수**가 정한다. 스레드는 비용이 거의 없다. 큐 하나당 약 30~40 MiB 다.
- 기본 스레드 수는 코어 수를 따르는 것으로 보인다(12코어에서 14). 큰 노드에서도 메모리 기본값에는 영향이 작다.
- 남은 측정: verbs provider(RDMA 등록 메모리)와 dfuse 캐시 옵션별 차이.

## 부록 B. 1단계 구현과 레인 B 실기 (2026-11-27)

**구현.** 드라이버는 daos-csi !10(edcacf9e), 차트는 daos-operator !133(bb179fa5) 이다.

- `FuseRunner` 를 `PodRunner` 로 구현했다. stage·publish·복구 흐름은 바꾸지 않았다.
- 노드 플러그인 플래그는 `--mount-mode=pod` 이고, 차트 값은 `csi.mountMode: pod` 다. 기본값은 `process` 다.

**이 ADR 본문과 다르게 정한 것:**
- **CPU 상한을 두지 않는다.** 요청과 한도를 같게 둔 Guaranteed 는 CPU 상한이 있어야 성립하는데, 그러면 볼륨 I/O 가 throttle 된다.
  그래서 메모리만 요청과 한도를 같게 두고, CPU 는 요청(100m)만 둔다. QoS 는 Burstable 이고, 퇴출 순위는 `system-node-critical` 우선순위로 지킨다.
- **상태 파일을 계속 볼륨 상태의 원천으로 쓴다.** 마운트 파드는 레이블과 애노테이션(마운트 지점, 소스)으로 채택과 고아 판정에 쓴다.
  고아 판정 기준은 "상태 파일이 없는 마운트 파드"다.
- **마운트 파드 스크립트가 죽은 dfuse 를 그 자리에서 다시 띄운다.** 죽은 마운트를 걷어 낸 뒤 다시 띄우므로 컨테이너 재시작 back-off 가 없다.
  이렇게 해도 앱 파드의 bind 는 돌아오지 않는다(4절). 새 앱 파드부터 정상이다.

**리뷰 반영(daos-csi !10, 387a3c39·이후):** 마운트 파드 표식 레이블 `csi.daos.gluesys.com/mount-pod` 를 추가하고, 소유자 Node UID 는 파드를 만들 때마다 조회한다. 마운트 파드의 컨트롤러를 Node 로 두었다(5절 drain). 그 밖에 세 가지를 고쳤다.
- 상태 파일을 읽지 못했거나 마운트가 아직 pod 에 bind 된 마운트 파드는 고아로 보지 않는다.
- API 호출에 상한을 두었다.
- 63자를 넘는 노드 이름도 레이블로 쓸 수 있게 했다.

**아직 넣지 않은 것(다음 단계):** 4절의 `remountOnRecover`·VolumeCondition 보고, 5절의 preStop drain 대기. 모드 혼재는 다루지 않고 6절 절차로 대신한다.

**레인 B 실기.** 노드 플러그인과 마운트 파드는 클라이언트 노드에 있다. 이미지는 이 브랜치를 로컬에서 빌드했다. 앱 파드는 UID 1001 이고, PVC 의 rootUID 는 1001 이다.

| 시험 | 결과 |
|---|---|
| PVC → 마운트 파드 생성, 볼륨 루트 소유자 | 마운트 파드 1개, `/data` 1001:1001 0770 |
| 앱이 쓰는 중에 노드 플러그인 파드 삭제 | **쓰기 오류 0**(130회). 마운트 파드는 같은 UID 에 재시작 0, 새 플러그인이 채택("recovered dfuse mount") |
| `helm upgrade` 로 노드 플러그인 RollingUpdate | **오류 0**(누적 262회), 마운트 파드 그대로 |
| 업그레이드 뒤 새 PVC | 두 번째 마운트 파드로 붙음, 쓰기·소유자 정상 |
| 마운트 파드 안의 dfuse 강제 종료(kill -9) | 그 볼륨만 `ENOTCONN`, 다른 볼륨은 정상. 스크립트가 dfuse 를 다시 띄움(컨테이너 재시작 0). 앱 파드를 다시 만들면 정상이고, 그 전에 쓴 데이터(234회분)가 남아 있음 |
| 앱 파드·PVC 삭제 | 마운트 파드 0, 노드의 FUSE 마운트 0, 상태 파일 0, PV·DaosContainer 정리 |

**리뷰 반영본 재실기 (2026-11-27).** 드라이버 dc836363, 차트 87d89a6e. 앱이 계속 쓰는 상태에서 했다.

| 시험 | 결과 |
|---|---|
| 노드 플러그인 파드 삭제(누적 재시작 4회) | **쓰기 오류 0**(누적 795회). 마운트 파드는 같은 UID, 재시작 0 |
| 상태 파일을 숨기고 플러그인 재시작 | 마운트 파드를 지우지 않음("bound into pods; left in place"). 플러그인 컨테이너의 mountinfo 에서 마운트 지점과 앱 파드 bind 가 같은 장치로 보였다 |
| 상태 파일도 bind 도 없는 마운트 파드(손으로 만듦) | 플러그인 재시작 때 삭제·언마운트. 진짜 마운트 파드는 그대로 |
| 소유자 Node | ownerReference 의 UID 가 Node 와 일치, 약 6분 동안 가비지 컬렉터가 지우지 않음 |
| 5절 drain 3단계 | 1단계 `--pod-selector='!csi.daos.gluesys.com/mount-pod'` 로 앱만 퇴출, unstage 로 마운트 파드·FUSE 마운트·상태 파일 0, 3단계 전체 drain 정상. 드라이런에서 마운트 파드는 drain 을 막지 않았다 |

고아 마운트 파드를 지운 뒤 빈 마운트 디렉터리가 남는다. 동작에는 영향이 없다. → daos-csi !12 에서 정리했다(부록 B-1).

### B-1. 고아의 빈 마운트 디렉터리 (daos-csi !12, 27779922)

- 고아 마운트 파드를 지운 뒤, 파드가 사라지면 그 마운트 디렉터리를 지운다. 경로 잠금을 잡고 파드가 없는지와 마운트가 아닌지를 다시 확인한 뒤에만 지운다.
- 그 사이 플러그인이 재시작해 지우지 못한 디렉터리는 다음 기동의 복구에서 정리한다. `mounts` 아래에서 상태 파일에도 마운트 파드에도 없고, 비어 있고, 마운트가 아닌 디렉터리가 대상이다.

### B-2. e2e 회귀 시험과 종료 결함 (2026-11-27)

**회귀 시험.** daos-operator !135(e7b42d8a)가 Tier 1 case 16 을 넣었다. 릴리스를 `csi.mountMode: pod` 로 바꾼 뒤 다음을 본다.

- 앱 파드가 파일 하나를 열어 둔 채 0.2초마다 64 KiB 를 덧붙이고 새 파일을 만든다.
- 그 상태에서 노드 플러그인을 두 번 재시작한다(파드 삭제, `rollout restart`).
- 합격 기준: 쓰기 오류 0, 연속한 성공 사이의 간격 3초 미만, 마운트 파드의 UID 와 재시작 횟수 불변, 새 파드에서 읽은 해시 일치, unstage 뒤 마운트 파드 0, 볼륨 삭제 완료.

**이 시험이 찾은 결함.** 드라이버 edcacf9e 에서 본문은 통과했지만 정리 단계의 볼륨 삭제가 12분 동안 `DER_BUSY` 로 실패했다.

- 원인: 마운트 파드 스크립트가 종료할 때 dfuse 에 SIGTERM 을 먼저 보냈다. dfuse 에는 SIGTERM 처리기가 없어서 컨테이너 핸들을 연 채 죽는다. 그 핸들은 풀의 핸들을 evict 하기 전까지 남는다.
- `process` 모드에는 이 문제가 없다. NodeUnstage 가 언마운트로 dfuse 를 끝내기 때문이다.
- 같은 스크립트였던 위 첫 실기에서는 앱 파드·PVC 삭제 뒤 DaosContainer 가 정리됐다. 그때 왜 통과했는지는 확인하지 못했다. 그래서 이 결함은 매번 나타나지 않을 수 있다.

**수정 (daos-csi !13, 39d18a96).** 종료 순서를 바꿨다.

1. `fusermount3 -u` 로 언마운트한다. dfuse 가 컨테이너를 닫고 스스로 끝난다.
2. 언마운트가 실패하면 바로 SIGTERM 을 보낸다.
3. 언마운트는 됐는데 dfuse 가 20초 안에 끝나지 않으면 SIGTERM 을 보낸다. 마운트가 아직 파드에 bind 되어 있으면 이렇게 된다. 20초는 파드의 종료 유예 30초보다 짧게 잡았다.

2·3 의 경우에는 핸들이 남을 수 있다. 정상 unstage 는 bind 가 모두 풀린 뒤이므로 1 로 끝난다.

**결과.** 드라이버 39d18a96 으로 case 16 이 볼륨 삭제까지 통과했다(파이프라인 71566, 한 번 실행).

| 재시작 방법 | 가장 긴 쓰기 간격 | 쓰기 오류 |
|---|---|---|
| 노드 플러그인 파드 삭제 | 213 ms | 0 |
| `rollout restart` | 213 ms | 0 |

**실기에서 얻은 것.** 마운트 파드 시험은 unstage 에서 끝내지 말고 볼륨 삭제(컨테이너 파기)까지 본다.

## 부록 C. 2단계 구현과 레인 B 실기 (2026-11-30)

**구현.** 드라이버는 daos-csi `feat/mount-pod-stage2`(8a7eb19, 리뷰 반영 d039c65), 차트는 daos-operator `feat/csi-mount-pod-stage2` 다. 4절과 5절에서 미뤄 둔 세 가지를 넣었다.

- **preStop drain 대기(5절).**
  - 마운트 파드가 kubelet 디렉터리를 읽기 전용·HostToContainer 로 본다.
  - preStop 훅은 mountinfo 에서 자기 마운트와 장치 번호가 같은 `<kubelet>/pods/` 아래 마운트가 남아 있는 동안 기다린다.
  - 상한은 `--mount-drain-wait`(기본 5분, 차트 `csi.mountPod.drainWait`)다. 종료 유예는 상한에 30초를 더한다.
  - 정상 unstage 에서는 bind 가 이미 없어 바로 끝난다.
- **감지와 보고(4절).**
  - 플러그인이 10초마다 게시된 target 을 본다. ENOTCONN 이면 마운트 파드에 Event(`MountLost`·`Remounted`·`RemountFailed`)를 문제마다 한 번 남긴다.
  - `NodeGetVolumeHealth`(GET_VOLUME_HEALTH)는 그 볼륨을 `INACCESSIBLE` 로 보고한다.
- **`remountOnRecover`(4절).**
  - 상태 파일에 게시된 target 과 읽기 전용 여부를 적는다.
  - dfuse 가 돌아오면 target 마다 새 마운트를 다시 bind 한다. 앱 파드는 지우지 않는다.

**본문과 다르게 정한 것:**
- **VolumeCondition 대신 NodeGetVolumeHealth.** CSI 1.13 이 `NodeGetVolumeStats` 의 VolumeCondition 필드를 없애고 `NodeGetVolumeHealth`(알파)로 옮겼다.
  `NodeGetVolumeStats` 는 지금처럼 오류로 답한다. 그 RPC 를 부르는 쿠버네티스 구성 요소는 아직 확인하지 못했으므로 **사람이 보는 신호는 Event 다.**
- **Event 는 PVC·앱 파드가 아니라 마운트 파드에 남긴다.** 노드 플러그인의 권한은 자기 네임스페이스로 좁혀 두었다(3절).
  차트 Role 에 events `create/patch` 만 더했다.
- **다시 bind 는 죽은 마운트를 내리지 않고 그 위에 겹친다.** 첫 실기에서 죽은 target 을 내리고 새로 bind 했더니, 호스트 경로는 돌아왔지만 컨테이너의 `/data` 는 죽은 마운트 그대로였다.
  컨테이너의 마운트는 target 마운트의 slave 복사본이라, 그 **위에** 올린 마운트만 전파된다(JuiceFS 와 같은 방식). 그래서 unpublish 는 마운트가 없어질 때까지 여러 번 내린다.
- **다시 bind 는 peer group 마다 한 번이다.** 한 마운트를 bind 한 target 들은 하나의 peer group 이다. 그래서 그중 하나 위에 올린 마운트가 나머지 target 과 그 컨테이너에 모두 전파된다.
  - 리뷰 반영 실기에서 읽기 전용 파드와 쓰기 파드가 둘 다 두 층을 받았다. 맨 위가 쓰기 층이라 **읽기 전용 파드가 쓸 수 있었다.**
  - 그래서 그룹마다 한 번만 올리고, 나머지 target 이 살아났는지 확인한다.
  - 그룹은 각 target 맨 위 마운트의 `shared:N`(mountinfo)으로 가린다. 한 그룹 위에 올린 마운트는 그 slave 그룹(`master:N`)에도 전파된다. 그래서 mountinfo 전체의 master→slave 관계를 따라 닿는 범위(전이적, 타깃이 아닌 마운트 경유 포함)를 구하고, 그 안에 반대 모드 target 이 있으면 거부한다. 전파는 slave 에서 master 로, 형제 slave 그룹 사이로는 가지 않으므로 그쪽은 각자 다시 bind 한다. mountinfo 를 못 읽거나, 빠졌거나 `shared` 가 없는 target 이 있으면 볼륨 전체를 한 그룹으로 본다(모르면 전파된다고 본다).
  - 닿는 범위 안에 읽기 전용과 쓰기 target 이 섞여 있으면 다시 bind 하지 않고 `RemountRefused` 를 남긴다. 한 번의 마운트로는 두 쪽 모두에 맞출 수 없다.
    살아 있는 target 도 센다. 검사 도중 dfuse 가 죽으면 읽기 전용 target 은 살아 있다고 보였어도 같은 그룹이라 쓰기 층을 받는다.
  - 서로 다른 그룹은 각자의 모드로 따로 다시 bind 한다.
- **읽기 전용 target 은 처음부터 읽기 전용인 마운트를 올린다.** `bind,ro` 는 bind 한 뒤 읽기 전용으로 remount 한다. 그런데 bind 는 쓰기 가능한 상태로 전파되고, remount 플래그는 복사본에 전파되지 않는다.
  그래서 플러그인 컨테이너 자기 네임스페이스의 private 경로에 `bind,ro` 를 먼저 만들고, 그 마운트를 target 에 bind 한다. bind 는 읽기 전용 플래그를 복사한다.
- **복구는 마운트 파드를 새로 만들거나 바꾸지 않는다.** 플러그인 시작 때의 복구(`recoverOne`)도 pod 모드에서는 같은 `Recover` 를 쓴다. 마운트 파드를 만드는 것은 이 노드에 배정된 파드의 요청(NodeStage, 또는 staged 상태에서 마운트 파드가 없을 때의 NodePublish)뿐이다. kubelet 은 이 노드에 배정된 파드에만 그 요청을 보내므로, 비우는 중인 노드에 마운트를 되살리지 않는다. 사라진 마운트 파드는 drain 이나 운영자가 지운 것이다. 다시 만들면 비우는 중인 노드에 마운트가 되살아난다.

**레인 B 실기.** 서버 노드는 1 rank(NVMe)이고 클라이언트 노드는 따로 있다. 노드 agent 를 쓰고 `drainWait` 는 2분으로 두었다.
PVC 는 `remountOnRecover` 를 켠 것과 끈 것 두 개다. 앱 파드는 0.5초마다 새로 열어 덧붙이고, SIGTERM 을 받으면 10초 동안 1초마다 쓴다.

| 시험 | 결과 |
|---|---|
| 마운트 파드 안의 dfuse 를 `kill -9`(remount 켬, 앱 HostToContainer) | 스크립트가 dfuse 를 다시 띄우고 플러그인이 다시 bind 했다. **쓰기가 약 9초 뒤 회복**(실패 17회), `Remounted` Event |
| 같은 조작(remount 끔) | 계속 ENOTCONN. `MountLost` Event 한 번, 앱 파드는 그대로 |
| 앱 파드와 마운트 파드를 같은 순간에 삭제(drain 의 동시 퇴출 재현) | **두 앱 모두 종료 중 10초 쓰기 10/10 성공.** 마운트 파드는 앱이 끝난 뒤 내려갔다(삭제 뒤 13초에 모두 사라짐) |
| 앱이 쓰는 중에 마운트 파드만 삭제 | preStop 이 2분 기다린 뒤 종료, 141초 만에 사라짐(유예 150초). 그동안 쓰기 오류 0 |
| 정상 unstage(앱 파드 삭제) | preStop 대기 없이 10초 안에 마운트 파드 종료 |
| 쓰는 중에 노드 플러그인 `rollout restart`(1단계 회귀) | 쓰기 오류 0, 마운트 파드 그대로 |

**실제 `kubectl drain` (2026-12-01).** 앱은 Deployment 둘(remount 켬·끔)이고, `drain <클라이언트 노드> --ignore-daemonsets --delete-emptydir-data` 를 `--force` 없이 돌렸다.
- drain 이 12초 만에 끝났다. 앱 두 개와 마운트 파드 두 개가 함께 퇴출됐다.
- 두 앱 모두 **종료 중 10초 쓰기 10/10 성공**이다. 마운트 파드는 앱이 끝난 뒤 종료됐다.
- 노드에 FUSE 마운트·상태 파일이 남지 않았다.
- uncordon 뒤 앱과 마운트 파드가 다시 떴고, 종료 중에 쓴 마지막 기록이 볼륨에 남아 있었다.
- 볼륨 삭제는 35초 만에 끝났다. dfuse 를 강제로 죽이지 않았으므로 `DER_BUSY` 가 없었다.
- 클러스터 오토스케일러는 부록 D 에서 다룬다.

**리뷰 반영본 읽기 전용 실기 (d039c65).** 한 PVC 를 파드 둘이 HostToContainer 로 쓰고 dfuse 를 `kill -9` 했다.

| 파드 구성 | 결과 |
|---|---|
| 쓰기 + 읽기 전용 | 다시 bind 하지 않음, `RemountRefused` 두 건, 두 파드 모두 ENOTCONN 유지 |
| 읽기 전용 둘 | 둘 다 회복, 쓰기는 `Read-only file system`, 읽기 정상, 파드마다 층 하나 추가 |
| 쓰기 둘 | 둘 다 회복, 쓰기·읽기 정상, 파드마다 층 하나 추가 |

peer group 기준 재실기(d742e57)도 세 경우 모두 같았다. 플러그인 컨테이너의 mountinfo 에서 두 파드의 target 은 모두 `shared:535` 였고(staging 은 `shared:536`),
그래서 쓰기 + 읽기 전용은 실제 그룹 비교로 거부됐다.
- **볼륨 삭제가 `DER_BUSY` 로 걸렸다.** `kill -9` 로 죽인 dfuse 와, 상한을 넘겨 신호로 끝난 dfuse 가 컨테이너 핸들을 연 채 사라졌기 때문이다(부록 B-2 와 같은 성질).
  `dmg pool evict` 뒤 두 컨테이너가 바로 파기됐다. dfuse 가 비정상 종료한 볼륨을 지울 때의 운영 절차로 README 에 적는다.

## 부록 D. 클러스터 오토스케일러 (2026-12-01)

**확인 방법.** cluster-autoscaler 1.31.5(레인 B 의 Kubernetes 1.31 과 같은 마이너)의 노드 축소 시뮬레이터(`simulator.RemovalSimulator`)를
그대로 돌렸다. 마운트 파드는 `podSpec` 이 실제로 만드는 객체를 JSON 으로 뽑아 넣었고, 앱 파드는 ReplicaSet 소유다.
후보 노드 n1 에 둘을 두고 빈 노드 n2 를 받을 곳으로 두었다. 1.37 의 규칙 목록·`replicatedKind`·로컬 볼륨 판정은 1.31 과 같다.

| n1 의 파드 | 결과 |
|---|---|
| 앱만(process 모드) | 축소 가능 |
| 앱 + 마운트 파드(표식 없음) | **막힘: NotReplicated.** 소유자가 Node 라서다. 오토스케일러는 ReplicationController·Job·ReplicaSet·StatefulSet 만 복제된 파드로 본다 |
| 위 + `--skip-nodes-with-custom-controller-pods=false` | **막힘: LocalStorageRequested.** hostPath(staging·agent·dev·kubelet) 때문이다 |
| 마운트 파드에 `safe-to-evict-local-volumes` 만 | 막힘(NotReplicated) |
| 마운트 파드에 `safe-to-evict: "true"` | 축소 가능. 앱과 마운트 파드가 함께 옮길 대상이 된다 |

**결정.** 마운트 파드에 `cluster-autoscaler.kubernetes.io/safe-to-evict: "true"` 를 기본으로 단다(`--mount-safe-to-evict`, 차트 `csi.mountPod.safeToEvict`).
- 마운트 파드는 그 볼륨을 쓰는 앱 파드를 따라간다. 앱이 다른 노드로 가면 그 노드에서 stage 가 새 마운트 파드를 만든다.
  노드 축소를 마운트 파드가 따로 막을 이유가 없다. process 모드와 같은 동작이 된다.
- 오토스케일러의 실제 축출(`core/scaledown/actuation/drain.go`)은 우선순위 그룹마다 파드를 동시에 퇴출하고 사라질 때까지 기다린다.
  `kubectl drain` 과 같은 형태라 부록 C 의 실기가 그대로 성립한다. `--drain-priority-config` 를 쓰면 낮은 우선순위부터 퇴출하므로
  system-node-critical 인 마운트 파드가 마지막이 된다.
- 종료 유예는 파드 값과 `--max-graceful-termination-sec`(기본 600초) 중 작은 값이다. 기본 drain wait 5분이면 유예 330초로 안에 든다.
  570초를 넘기면 축소 때 잘리므로 플러그인이 시작할 때 경고한다.
- PDB 가 앱 파드 퇴출을 막으면 마운트 파드는 drain wait 뒤 종료한다. `kubectl drain` 과 같은 성질이고 drain wait 의 한계다.
- 플러그인이 재시작하면서 떠 있는 마운트 파드를 이어받을 때(Start·Recover), 표식을 설정에 맞게 patch 한다. 이전 빌드가 만든 파드도 교체 없이 표식을 얻는다.
  - 단, preStop 대기가 없는 파드(2단계 이전)에는 달지 않는다. 오토스케일러가 종료 중인 앱 밑에서 dfuse 를 내리게 되기 때문이다.
  - 시작 복구에서는 마운트가 돌아온 볼륨들의 표식을 **백그라운드에서** 다시 맞추고(`markAutoscaler` → `SyncAutoscalerMark`), 실패하면 복구 재시도와 같은 횟수·간격으로 다시 시도한다.
    복구 루프는 볼륨을 직렬로 돌고 그 뒤에야 gRPC 를 받으므로, 표식 확인을 거기 두면 API 서버가 응답하지 않을 때 볼륨마다 API 제한 시간(15 s)이 쌓여 새 stage 까지 늦어진다.
    `Recover` 자체와 stage 중(Start)의 실패는 로그만 남긴다. 재연결 루프도 `Recover` 를 쓰므로, 표식 때문에 돌아온 dfuse 의 재바인드를 건너뛰면 안 된다.
- 실제 오토스케일러를 붙인 축소 실기는 하지 않았다. 레인 B 에는 노드를 지우고 만드는 클라우드 공급자가 없다.

## 부록 E. 미결 4~6 (2026-12-02)

구현은 daos-csi !17 과 daos-operator !148 이다. 실기는 레인 B(Kubernetes 1.31.14)의 클라이언트 노드(allocatable 메모리 15.2 GiB, maxPods 110)에서 했다.

### E-1. critical 우선순위와 쿼터 (미결 4)

- API 서버의 `AdmissionConfiguration` 에 `limitedResources`(pods, PriorityClass `system-node-critical`·`system-cluster-critical`)가 있으면
  그 우선순위 파드는 **같은 우선순위를 scopeSelector 로 담은 ResourceQuota 가 있는 네임스페이스에서만** 만들어진다. 다른 곳에서는
  `insufficient quota to match these scopes` 로 거부된다. GKE 가 이렇게 설정돼 있다.
- 마운트 파드만의 문제가 아니다. 노드 플러그인 DaemonSet, hostMounts, operator 가 만드는 agent·server·hostprep 파드가 모두 `system-node-critical` 이다.
- **결정:** daos-operator 차트가 릴리스 네임스페이스에 그 쿼터를 기본으로 만든다(`criticalPodQuota.enabled: true`, pods 1000000).
  제한이 없는 클러스터에서는 아무 영향이 없다(레인 B 에서 `pods: 6/1M` 로 세기만 함). CSI 를 켜면 DaosSystem 네임스페이스가 릴리스 네임스페이스와 같아야 하므로
  보통은 이것으로 충분하다. DaosSystem 을 다른 네임스페이스에 두면(operator 가 실행 중에 만든다) 그곳 쿼터는 사용자가 만든다. 차트가 미리 만들면
  네임스페이스가 없어서 설치가 실패하기 때문이다.
- 마운트 파드 생성이 이렇게 거부되면 stage 오류가 쿼터를 안내한다. 실제 `limitedResources` 설정은 레인 B 의 API 서버를 바꿔야 해서 실기하지 않았다(단위 시험만).

### E-2. 노드당 볼륨 수 (미결 5)

마운트 파드는 `spec.nodeName` 으로 고정돼 스케줄러를 거치지 않는다. 그래서 노드가 받을 수 있는지를 스케줄러가 보지 않는다.

**상한.** `--max-volumes-per-node=N` 을 `NodeGetInfo.max_volumes_per_node` 로 알린다. kubelet 이 CSINode `allocatable.count` 에 적고,
스케줄러의 NodeVolumeLimits 가 그 노드에 이 드라이버의 볼륨이 N 개를 넘게 될 파드를 거른다. **attach 가 없는 드라이버(`attachRequired: false`)에도
적용된다**(레인 B: N=50 에서 51번째 볼륨의 파드가 `1 node(s) exceed max volume count` 로 Pending). 값을 0 으로 바꾸고 플러그인을 재시작하면
`allocatable` 이 사라지고 그 파드가 배치됐다. 플러그인 재시작 동안 떠 있던 마운트 파드 50개는 그대로였다.

**실측(N=50, 앱 파드 5개 × 볼륨 10개, `daos-e2e` SX).**

| 항목 | 값 |
|---|---|
| PVC 51개 프로비저닝(Bound) | 1분 46초 |
| 앱 파드 생성 → Ready(볼륨 10개씩) | 33~49 s, 다섯 개 모두 50 s 안 |
| 마운트 파드 생성 → Ready | 1 s 이하(50개 모두) |
| dfuse RSS | 볼륨당 97 MiB(최소 97.1·최대 97.5), 합 4.8 GiB |
| 노드 메모리 requests | 13 138 MiB(allocatable 의 84 %) — 마운트 파드 50 × 256 MiB 가 대부분 |
| 노드 CPU requests | 5 220 m(43 %) — 마운트 파드 하나 100 m |
| 노드 파드 수 | 62 / 110 |

이 노드의 한도는 **메모리 requests 로 약 59개**다(파드 수로는 100개 남짓). 실제 RSS 는 requests 의 38 % 다.

**넘쳤을 때.** 상한을 끄고 볼륨 11개를 더 붙이자 마운트 파드 3개가 거부됐다. 사유는 `OutOfmemory` 가 아니었다.
마운트 파드가 `system-node-critical` 이라 kubelet 은 **자리를 만들려고 그 노드의 덜 중요한 파드를 축출하려 하고**, 축출할 것이 없으면
`UnexpectedAdmissionError: ... no set of running pods found to reclaim resources` 로 거부한다. 시험 앱에는 requests 가 없어 축출되지 않았다.
**메모리 requests 를 둔 앱이 있는 노드에서는 볼륨 하나를 더 붙이려다 다른 앱이 축출될 수 있다.** 상한을 두는 가장 큰 이유다.

- stage 오류는 kubelet 의 사유와 함께 상한·allocatable·maxPods 를 고치라고 안내한다(`OutOf*` 와 이 critical 형태 둘 다).
- 거부된 마운트 파드는 stage 가 그 자리에서 지운다. stage 가 한 번도 성공하지 않은 볼륨은 kubelet 이 unstage 하지 않으므로, 그대로 두면
  플러그인이 재시작할 때까지 남았다(레인 B 에서 3개가 남은 것을 보고 고침).
- **N 을 정하는 법:** `min(maxPods − 노드의 다른 파드 수, (allocatable 메모리 − 다른 파드 메모리 requests) / 마운트 파드 메모리,
  (allocatable CPU − 다른 파드 CPU requests) / 100m)`. 마운트 파드는 CPU 도 100m 을 요청한다(레인 B 의 12코어 노드에서 50개가 43 %).
  계산이 0 이하면 그 노드에 볼륨을 붙일 여유가 없다는 뜻이고, 플래그의 0 은 "제한 없음"이므로 그대로 주면 안 된다.
  기본값은 0(제한 없음)으로 둔다. 노드 크기가 환경마다 달라 하나로 정할 수 없다.

### E-3. HostToContainer 주입 (미결 6)

- **결정:** daos-operator 웹훅이 넣는다. 대상은 이 드라이버의 볼륨 가운데 `remountOnRecover: "true"` 인 것뿐이다. 바인딩된 PVC 는 PV 의
  volumeAttributes 를, 아직 바인딩 전이면 StorageClass 를 본다. 인라인 CSI·ephemeral 볼륨도 같다.
  - 컨테이너와 init 컨테이너의 volumeMount 중 `mountPropagation` 을 정하지 않은 것에만 넣는다. 사용자가 정한 값은 그대로 둔다.
  - 파드 애노테이션 `daos.gluesys.com/mount-propagation: "off"` 면 건드리지 않는다. 넣은 볼륨은 `daos.gluesys.com/mount-propagation-injected` 에 적는다.
  - 거부하지 않는다(failurePolicy Ignore). 웹훅이 없어도 파드는 돌고, dfuse 재기동 뒤 경로만 돌아오지 않는다(지금과 같음).
  - 서버·인증서·MutatingWebhookConfiguration 은 인터셉션 웹훅과 같이 쓴다. 둘 중 하나만 켜도 된다.
- **기본은 꺼짐이다.** 제외 네임스페이스 밖의 모든 파드 생성에 호출되므로, operator 가 내려가 있으면 파드 생성이 timeoutSeconds(기본 5 s)만큼 늦어진다.
  remountOnRecover 를 쓰는 클러스터에서 켠다.
- **실기:** HostToContainer 없이 만든 앱 파드에 웹훅이 넣었고(PVC 바인딩 전, StorageClass 경로), 마운트 파드의 dfuse 를 `kill -9` 하자
  쓰기 5회(약 3 s) 실패 뒤 같은 경로로 다시 썼다. 마운트 파드에 `Remounted` Event 가 남았다.
