# B1 정산에서 AWS B 마감본 읽기

B 복귀 때 닫는 계량의 AWS 객체는 `jammy-meter/jammy-b/raw/profile=solar/dt=YYYY-MM-DD/hour=HH/`에 있다. 배포 설정으로 허용한 각 UTC 시간의 봉인, manifest, Parquet을 읽는다. 기존 A 및 보충 계량은 해당 Garage 경로로 계속 읽는다. 같은 실행에서 두 저장소가 필요하면 객체별로 라우팅한다.

## 적용 전 확인

- 기존 `b1_settlement` 태스크 실행 Pod에 `B1_AWS_ARCHIVE_BUCKET`과 `B1_AWS_ARCHIVE_PREFIX`를 설정한다. 현재의 LocalExecutor 구성에서는 scheduler 값에 배치한다.
- 태스크와 같은 Pod에 B1 전용 AWS IAM Roles Anywhere helper를 붙여 `serve --port 9911 --hop-limit 1`로 실행한다. 사이드카에만 기존 B1 전용 인증서를 읽기 전용으로 마운트한다. Pod에 host networking을 사용하지 않으며, `127.0.0.1`은 프록시에서 제외한다.
- 기존 B1 전용 역할은 같은 시간 경로 목록에 대해 `s3:GetObject`와 접두어로 제한된 `s3:ListBucket`을 허용한다. 리전은 `ap-northeast-2`다. AWS 클라이언트가 helper에서 가져오는 단기 인증과 Garage 인증·CA를 독립적으로 쓰는지 확인한다. [배포 설정과 원복](b1-archive-rollout.md)
- Helm values를 합칠 때 기존 scheduler 환경변수·volume·container 항목이 유지되는지 렌더로 확인한다. 인증서의 PEM 값이나 AWS 세션 자격 증명을 values·로그에 넣지 않는다.

## 첫 실행과 원복

1. 기존 A Garage 봉인과 허용된 B AWS 봉인을 읽기 전용으로 각각 확인한다. B에서 봉인·manifest·Parquet의 SHA-256, 행 수, UTC 시간 범위와 닫힌 순번을 비교한다. 다른 B 시간대 요청이 차단되는지 확인한다.
2. 정산 대상 지시·설비·제어 이력을 확인한 후 운영 창에서 새 DAG 실행 1회와 같은 입력 재실행을 진행한다. 최초 저장 행, 같은 입력의 추가 0행, 재시도 로그를 보존한다. AWS 객체 읽기만 성공한 회차는 정산 성공과 구분한다.
3. 실패하면 새 DAG 실행을 중지하고 이전 이미지·scheduler 설정으로 복원한다. 기존 Garage 읽기와 정산 상태를 확인하고, 승인된 역할 범위나 원본 객체는 그대로 보존한다.
