# B1 정산 계보 수신기

새 정산이 커밋되면 PostgreSQL에서 입력 ID만 알린다. iMac 수신기가 승인된 경로로 해당 결과를 조회해 OpenMetadata에 봉인 경로와 SHA-256을 연결한다. 재접속 시와 하루 한 번은 입력 ID를 대조한다. 카탈로그 일시 오류로 실패한 행은 10분 뒤 재시도한다. 성공한 ID만 SQLite에 보관한다.

## 환경과 확인

- PostgreSQL 16, `psycopg[binary]==3.2.10`, iMac 루프백의 OpenMetadata 2.1.2를 사용한다.
- `~/.local/share/jammy-lineage/config/b1-reader.dsn`에 승인된 서비스 경로의 `jammy_analysis:5432`와 `lineage_reader`를 지정한다. OpenMetadata 로컬 자격 증명은 같은 작업 디렉터리의 `admin-password`에서 읽는다. 둘 다 소유자 전용 파일이다.
- `install-notification.sql`은 운영 DB 변경 승인 후 실행한다. 운영에 이미 적용됐으면 다시 실행할 필요가 없다. DB 역할은 로그인 차단 상태로 만든다. 운영 서비스의 접속 범위와 전용 로그인 활성화는 접속 경로 소유자가 확인한다. 데이터 VM의 팀원 관리 SSH 권한을 상시 수신기에 쓰지 않는다.
- 준비된 OpenMetadata에 `jammy_settlement_lineage` 저장 서비스와 `b1_settlement` 파이프라인이 있어야 한다. 실제로 사용하는 각 원본의 거점은 봉인 키로 판별한다.
- `python tools/lineage/receive_settlements.py`로 시작한다. 정산 등록은 매 회차 새 토큰을 가져오며, 프로세스 재시작은 승인된 iMac 실행 서비스에서 맡긴다.

```sh
python -m unittest discover -s tools/lineage -p 'test_*.py'
```

운영 확인은 기존 정산의 중복 0, 재연결 뒤 누락 등록, 새 실제 정산의 1분 이내 표시다. 원복은 수신기를 중지한 뒤 `rollback-notification.sql`로 트리거와 읽기 권한을 제거한다.
