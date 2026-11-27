<!-- SPDX-License-Identifier: Apache-2.0 -->
<!-- Copyright 2026 Gluesys Co., Ltd. -->

# ADR

이 저장소의 아키텍처 결정은 `exastor/daos-operator` 의 `doc/adr/` 에 모아 둔다(ADR-001 배포 모델, ADR-002 디바이스·네트워크, ADR-003 업그레이드). 이 저장소 고유 결정만 여기에 추가한다.

| ADR | 결정 |
|---|---|
| [csi-001](ADR-csi-001-node-plugin-dfuse.md) | 노드 플러그인: 볼륨당 dfuse 자식 프로세스 + 상태 파일 복구, 사이드카 agent |
| [csi-002](ADR-csi-002-mount-pod.md) | **승인** 볼륨별 마운트 파드로 dfuse 수명을 노드 플러그인에서 분리 |
