# dart-3track-scanner (v2.1 통합 배포 패키지)

기존 `dart-3track-scanner`의 GitHub Secrets와 `requirements.txt`를 그대로 유지하면서,
**① 3-Track 엄격 돌파 스크리닝**, **② 공시 서적 5권 기반 7개 시그널 표 + 30점 스코어링**,
**③ 평일 07:00~18:00 KST 10분 간격 실시간 수시 알람(중복 차단)**,
**④ 정기/수시 워크플로우 완전 분리(cron 충돌 및 `realtime` 오폴백 차단)**를 한 번에 업로드할 수 있도록 묶은 패키지입니다.

## 파일 목록
```text
dart-3track-scanner/
├── .github/
│   └── workflows/
│       ├── daily_dart_3track_scheduled.yml   # 정기 브리핑 전용 (평일 08:23 & 19:35 KST)
│       ├── daily_dart_3track_realtime.yml    # 수시 감시 전용 (평일 07:00~18:00 KST 10분 간격)
│       └── weekly_dart_event_stats.yml       # 과거 공시 수익률 통계 생성 (선택 · 일요일 11:00 KST)
├── cache/
│   └── alerted_rcept_nos.json                # 수시 메일 중복 발송 방지 상태 파일
├── reports/
│   └── .gitkeep                              # latest_candidates.json 및 Artifact 저장 폴더
├── tests/
│   └── test_scanner_smoke.py                 # API 키 없이 검증하는 스모크 테스트
├── .gitignore
├── criteria.json                             # 엄격 3-Track 기준 + realtime_alert 설정
├── dart_signal_rules.json                    # 7개 테이블 · [P-01A]~[P-08B] 정규식 규칙 마스터
├── realtime_signal_engine.py                 # 정규식 매칭 · 기재정정 병합 · 중복 차단 엔진
├── scanner.py                                # 메인 실행 파일 (--mode realtime / scheduled)
├── build_dart_event_stats.py                 # 선택 모듈: 과거 공시 수익률/베이지안 승률 산출기
├── requirements.txt                          # opendartreader, pandas, requests (기존 동일)
├── watchlist.json                            # 보유·관심종목 리스트 (기본값 [])
└── README.md
```

## 1. GitHub 업로드 방법 (파일 하나씩 생성 최소화)
### 방법 A: Git CLI (권장 — `.github` 숨김 폴더까지 한 번에 반영)
압축을 푼 `dart-3track-scanner` 폴더 안에서 아래 명령을 실행합니다.
```bash
git init
git add .
git commit -m "feat: upload dart-3track-scanner v2.1 package"
git branch -M main
git remote add origin https://github.com/<본인아이디>/dart-3track-scanner.git
git push -u origin main
```
기존 저장소에 덮어쓸 때는 기존 clone 폴더에 압축 해제한 파일들을 붙여넣은 뒤:
1. 기존 단일 워크플로우 `.github/workflows/daily_dart_3track.yml` 파일이 있다면 중복 실행 방지를 위해 삭제하세요.
2. `git add -A && git commit -m "upgrade: split workflows & v2.1 7-table scanner" && git push`

### 방법 B: GitHub 웹 업로드
1. 압축 해제 후 `dart-3track-scanner` 폴더 안의 파일/폴더를 모두 선택해 저장소의 `Add file → Upload files` 영역으로 드래그합니다.
2. macOS Finder/Windows 탐색기에서 `.github`, `.gitignore` 같은 숨김 파일이 보이지 않을 수 있으므로:
   - macOS: `Cmd + Shift + .`
   - Windows: 탐색기 `보기 → 표시 → 숨긴 항목` 체크
   로 숨김 파일이 함께 선택되었는지 반드시 확인하세요.

## 2. GitHub Secrets 설정 (기존과 100% 동일)
저장소 `Settings → Secrets and variables → Actions → Repository secrets`에 아래 4개만 등록합니다.
- `DART_API_KEY`: OpenDART 인증키
- `NAVER_USER`: 발송용 네이버 이메일 주소
- `NAVER_PW`: 네이버 SMTP 애플리케이션 비밀번호 (또는 계정 설정 비밀번호)
- `TO_EMAIL`: 수신 이메일 주소 (미설정 시 `NAVER_USER`로 발송)

## 3. `watchlist.json` 작성 예시
보유·관심종목은 악재(`T7_BEARISH_ALERT`) 공시도 즉시 수시 알람으로 수신됩니다.
```json
[
  {"code": "005930", "name": "삼성전자", "track": "Track A", "note": "핵심 관찰"}
]
```

## 4. 기존 대비 핵심 개선 사항 (cron 누락 · 충돌 방지)
1. **워크플로우 파일 완전 분리**: 기존 통합 파일의 `if/elif` cron 문자열 분기 오작동(오전 08:30 KST 충돌 및 `realtime` 폴백)을 원천 제거했습니다.
2. **시각 오프셋 배치**: 정기 브리핑을 `08:23 KST`(`23 23 * * 0-4`) 및 `19:35 KST`(`35 10 * * 1-5`)로 이동해 정시 부하 집중과 `*/10` 수시 슬롯 겹침을 피했습니다.
3. **`concurrency` + `git pull --rebase`**: 정기/수시 워크플로우가 겹쳐도 `git push` 충돌로 상태 파일이 꼬이지 않도록 `dart-3track-git-push` 그룹으로 직렬화했습니다.
4. **산출물 Artifact 백업**: 정기 실행 결과(`reports/latest_candidates.json`, `reports/latest_report_scheduled.html`)가 항상 Actions Artifact로 업로드됩니다.
5. **외부 스케줄러 보완(권장)**: GitHub Actions 기본 `schedule` 드롭을 완전히 방지하려면 `cron-job.org` 등 외부 스케줄러에서 `daily_dart_3track_scheduled.yml`의 `workflow_dispatch` API를 정시에 호출하는 방식을 병행할 수 있습니다.

## 5. 즉시 동작 테스트
- **로컬 테스트(API 키 불필요)**:
  ```bash
  python -m unittest tests/test_scanner_smoke.py
  python scanner.py --mode scheduled --dry-run
  ```
- **GitHub Actions 수동 테스트**:
  1. `Actions → DART 3-Track Scheduled Briefing → Run workflow` 실행
  2. `Actions → DART 3-Track Real-time Signal Alert → Run workflow` 실행
