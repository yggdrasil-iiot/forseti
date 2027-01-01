# forseti

forseti는 한 가지 원칙을 실행 가능한 형태로 구현한다. 부품에 영속 식별자(durable identity)가 부여되면 측정값이 이 식별자에 지연 바인딩(late-binding)되고, 비동기 업링크의 지연과 정정이 대사(reconcile)된다. 1단계(귀속, attribution)는 공정 샘플과 스테이션 점유(station occupancy)를 이벤트 시각(event time) 기준으로 조인해 유닛 방문마다 장비별(per-tool) 근거를 포함한 작업 레코드 하나를 방출한다. 2단계는 늦게 도착한 품질 이상(quality incident)을 영향받은 유닛으로 대사한다.

forseti에는 공장(plant)으로 나가는 쓰기 경로가 없다. yggdrasil 제품군의 애플리케이션은 공유 코드 없이 공개된 데이터와 와이어 계약(wire contract)으로만 결합한다.

## forseti가 적용되는 경우

(a) 장비 컨트롤러가 측정값과 같은 메시지에 유닛 ID, 방문 ID, 방문 중(visit-present) 신호를 함께 기록한다. 이때 forseti는 시간 조인 없이 귀속하며(`plc-stamped` 규칙), 귀속을 바꾸지 않고 점유 정보를 교차 검증할 수 있다.

(b) MES가 이미 공정 이력과 영향받은 유닛 조회를 제때 제공한다. forseti는 필요하지 않다.

(c) 기록 주체가 분리되어 있고(장비 컨트롤러, 검사, MES), 다음 이송(transfer) 전에 갱신된 목록이 필요하다. 바로 이 경우에 forseti를 적용한다.

## 저장소 구성

- `core/`: forseti-core, Java 17. 값 타입, RFC 8785 정규화 다이제스트, 릴리스 리더(release reader), Bifrost가 배포한 릴리스에서 규칙과 바인딩 프로파일을 불러오는 기능, 순수 함수로 구현한 단계별 판정 함수 두 개, ProgressTracker가 들어 있다. 어떤 엔진에도 의존하지 않으며 `cli/`에도 절대 의존하지 않는다.
- `cli/`: `forseti` 명령줄 도구. `generation new|promote|retire|list`, 엔진 없이 컷 배리어(cut barrier)를 거쳐 코어를 구동하는 참조 하네스(reference harness), 레코딩 빌더와 합성기, 이벤트 시각 리플레이, `forseti gate --engine core`가 들어 있다. `forseti run --engine core`에 `--lineage <파일>`을 지정하면 해당 파일에, 모든 Flink 실행에서는 실행 디렉터리의 `lineage.jsonl`에 실행의 시작, 완료, 실패를 OpenLineage 이벤트로 남기며, 이벤트의 각 출력에는 ODCS 데이터 계약의 해시가 담긴다.
- `cli/replay/`, `replay-kafka/`: 모든 외부 엔진이 기반으로 삼는 엔진 중립 리플레이 하네스(인터페이스 및 `kafka-clients` 4.2.2 기반 Kafka 구현체). `engine-flink/`: Flink 2.2.1 1단계·2단계 잡과 `flink` 엔진 프로바이더로, 의존성과 함께 `engine-flink/target/engine/`에 패키징된다.
- `bridge/`: MQTT 입력을 받아 Kafka로 출력하는 `forseti-bridge` 프로세스(`bridge/target/forseti-bridge.jar`). 브로커에서 Sparkplug B 프레임을 읽어 Kafka 토픽(기본값 `ot.messages`, `ot.sessions`, `ot.dead-letter`)에 쓰며, 선택 가능한 hold 단계와 실행 기록(run record)을 포함한다. 브리지는 Muninn의 Q-wire v1 계약(명시된 결측값)의 `missing_reason`을 멤버 레코드에 실어 전달하며, 계약 사본은 `docs/contracts/upstream/q-wire.md`에 고정되어 있다. 1단계는 이전과 같이 이런 멤버를 계속 거부하고 거부 참조에 `missingReason`을 기록한다. `--joining-devices`로 등록한 장치의 체결 결과 기록(Q-wire event v2 초안)은 브리지가 메시지 자체의 형식을 검사한 뒤 그룹, `recordKind`, 멤버 타입과 함께 `ot.messages`에 쓴다. 코어와 오라클은 녹화 매니페스트의 `joiningDefinitions`에 등록된 장치의 체결 기록을 정의와 대조해 처분 장부에 남기고, 표본 판정·커버리지·이벤트 시간에는 쓰지 않는다. 1단계는 컷이 닫힐 때 체결 기록을 묶어 각 결과가 어느 차체 방문에 속하는지와 어떤 번호가 비었는지를 `forseti.joining-results`에 남긴다. 모든 결과가 도착했다고 판정하지는 않는다. 실제 체결 장치로는 아직 확인하지 않았으며, 기록 보존 기간을 정하기 전에는 장치를 등록하지 않는다. `--session-store <dir>`를 지정하면 브리지는 열린 세션을 파일에 저장한다. 멈추거나 강제 종료된 뒤 다시 시작하면 프레임을 받기 전에 남아 있던 세션마다 `session-down`을 써 중단 시간이 정상 구간으로 남지 않게 한다. 브리지를 다시 시작하지 않을 때는 `--close-sessions true`로 이 정리만 하고 끝낼 수 있으며, 보장하지 않는 사항은 설계 문서에 적혀 있다.
- `loop/`: 라이브 루프의 드라이버이자 레코더인 `forseti-loop`(`loop/target/forseti-loop.jar`). `topics`, `preflight`, `drive`, `record`, `deployment`, `stack-check` 하위 명령을 제공한다.
- `live/`: 라이브 스택. `docker-compose.yml`(다이제스트로 지정한 HiveMQ CE 2026.5와 Apache Kafka 4.2.2), `stack-lock.json`(이미지 다이제스트와 Bifrost·Muninn 커밋 및 jar 해시), `logback.xml`이 들어 있다. 라이브 루프 설명은 `docs/LIVE-LOOP.md`에 있다.
- `engine-fixtures/`: 엔진 시나리오(공유 raw 배치(shared raw placement)의 모든 딜리버리 3단계(step 3) 시나리오, 전용 배치의 baseline과 smoke, 두 raw 배치 모두의 injection 24, 그리고 batch 간격 x2·x1/2 기준 baseline)와 각 잠금 파일.
- `oracle/`: 매 컷마다 sort-and-sweep 방식으로 모든 활성 행(live row)을 처음부터 다시 계산하는 독립된 Python 오라클. Java 모듈과 코드를 전혀 공유하지 않으며, 둘은 JCS 벡터 파일, 레코딩, 컷 로그, 릴리스 바이트, 저널 파일에서만 만난다.
- `gate/`: 어설션 매니페스트 `core-assertions.json`(어설션 82개), 샤드 계획 `core-shards.json`, 네거티브 컨트롤(negative control) 계획 `core-negative-controls.json`. Flink 엔진용으로 `flink-assertions.json`(어설션 67개), `flink-shards.json`, `flink-negative-controls.json`, 요구사항 매니페스트 `flink-requirements.json`이 있다.
- `fixtures/`: 레지스트리 픽스처, 시나리오 파일과 잠금 파일, 커밋된 smoke 레코딩 3개, 라이브 루프 시나리오(`live-scenarios/`)와 커밋된 라이브 레코딩(`live-recordings/`).
- `vectors/jcs-vectors.json`: 두 테스트 스위트가 모두 실행하는 정규 형식(canonical-form) 벡터. `schemas/`: 점유 및 이상(incident) 스키마, 리니지 facet 스키마, 출력 저널의 ODCS 데이터 계약(`forseti-journals-1.4.0.odcs.json`).
- `scripts/`: `gate-then-promote.sh`, `check-control-report.py`, `check-ascii-names.sh`, `check-dependency-closure.sh`. `prepare-signed-live-fixtures.sh`는 종료 시 삭제되는 일회용 Bifrost 키로 서명한 라이브 레시피 픽스처를 발행하고, `check-signed-live-fixtures.sh`는 Muninn이 서명된 입력을 받아들이고 서명되지 않았거나 변조된 입력을 거부하는지 오프라인으로 검증하며, `build-live-jars.sh`는 잠금 파일에 적힌 jar를 빌드한다. `check-lineage.py`는 파일만 읽어 판정에서 실행, 설비 정의, 매핑 릴리스, 원천 토픽 구간까지 연결이 이어지는지 확인한다.
- `docs/CORE-GATE.md`: 어설션 표, 시나리오, 형식, 컨트롤. `docs/FLINK-GATE.md`: Flink 리플레이 게이트, 샤드와 컨트롤, `forseti requirements`, 결정성(determinism) 검증. `docs/ENGINE-ASSUMPTIONS.md`: 어댑터가 전제하는 엔진 동작과 이를 확인하는 테스트. `docs/LIVE-LOOP.md`: 라이브 루프, 스택, 주기, 설정. `docs/superpowers/`: 설계 명세와 딜리버리 계획.

## 코어 게이트 실행

```bash
mvn -B -ntp install
python -m pip install -e "oracle[dev]"
python -m pytest -q oracle
java -Xmx6g -Dforseti.gate.horizonXmx=6g -jar cli/target/forseti.jar gate --engine core --out build/gate --state build/gate/state --python "$(command -v python)"
```

마지막 줄은 `assertions run 82 / expected 82`이며, 모든 어설션이 실행되고 성립했을 때만 종료 코드가 0이다. 게이트는 커밋되지 않은 모든 레코딩을 만들고, 각 레코딩을 커밋된 잠금 파일과 대조해 검증한 뒤 참조 하네스를 실행해, 모든 시나리오의 완료된 컷마다 하네스 저널과 오라클 결과를 비교한다. `--shard <name>`으로 계획의 샤드 하나만 실행할 수 있고, `--aggregate <dir>`로 샤드 리포트 전체에 걸친 교차 시나리오 어설션을 평가한다. CLI에서 실행하는 수명 주기:

```bash
FORSETI_GATE_JAVA_OPTS=-Xmx6g bash scripts/gate-then-promote.sh build/gate-e2e "$(command -v python)"
```

이 스크립트는 게이트를 실행하고, 승인되지 않은(unaccepted) 코어 범위는 승격이 거부됨을 보인 뒤, `horizon-planned-late`의 기준 세대(base generation)를 승격하고 이어서 이벤트 시각 리플레이 세대를 승격해 기준 세대를 퇴역시키며, 기준 저널 바이트가 변하지 않았는지 확인한다.

## 네거티브 컨트롤

8개 컨트롤로 게이트 어설션이 실패할 수 있음을 증명한다: `processing-time`, `drop-late`, `no-cascade`, `lenient-oracle`, `first-wins`, `station-granularity`, `ignore-session-gap`, `wrong-rules-pin`. 각 컨트롤은 의도한 어설션이 속하거나 그 입력을 공급하는 샤드에서 동일한 매니페스트, 샤드 계획, 픽스처, 시드, jar로 실행되며, 의도한 어설션이 실패한 상태로 종료 코드 1을 반환해야 한다. 크래시나 누락된 실행은 의도한 실패로 인정되지 않으며, 컨트롤 리포트로는 승격을 승인할 수 없다. 예시:

```bash
java -jar cli/target/forseti.jar gate --engine core --negative-control first-wins --shard hand-made --out build/controls/first-wins/hand-made --python "$(command -v python)"
python -I scripts/check-control-report.py build/controls/first-wins/hand-made/report.json $? first-wins hand-made
```

`docs/CORE-GATE.md`에 각 컨트롤의 변이(mutation), 샤드, 의도한 실패 목록이 정리되어 있다.

## Flink 엔진 실행

```bash
mvn -B -ntp install
java -Xmx3g -Dforseti.engine.path=engine-flink/target/engine -jar cli/target/forseti.jar gate --engine flink --shard inj-stage1 --out build/flink-shards/inj-stage1 --python "$(command -v python)"
java -Xmx3g -Dforseti.engine.path=engine-flink/target/engine -jar cli/target/forseti.jar requirements --engine flink --gate-report build/flink/report.json --out build/requirements --python "$(command -v python)"
```

게이트는 고정된 Kafka 이미지를 Docker로 띄웠다가 종료 시 제거하고, 각 Flink 잡을 전용 application-mode 클러스터에서 실행한 뒤 모든 실행 결과를 매 컷마다 오라클과 비교한다. `assertions run N / expected 67`을 출력하며, 모든 어설션이 실행되고 성립했을 때만 종료 코드 0으로 종료한다. CI는 모든 pull request마다 `gate/flink-shards.json`의 샤드 단위로 게이트를 실행하고, 9개 네거티브 컨트롤과 집계(aggregate)도 함께 실행한다. `forseti requirements`는 두 raw 배치 모두에서 injection 24와 비교 항목 5를 실행하고, 각 요구사항을 pass, miss, error 중 하나로 기록한다. 모든 요구사항을 실행하고 기록하면 0으로 종료하며(실행 중 크래시가 나면 1), 엔진 적격성(engine eligibility) 줄은 별도로 출력한다. 이 명령은 main 푸시, 야간 정기(nightly), 수동 요청 시에만 실행되며 pull request에서는 절대 실행되지 않는다. 자세한 내용은 `docs/FLINK-GATE.md`에 있다.

캡처한 라이브 녹화를 Flink 엔진으로 재생해, 어떤 엔진도 실행하기 전에 등록한 기준선과 컷 단위로 비교할 수 있다. 기준선은 캡처와 레지스트리만으로 산출해 `reference.json`과 `reference.sha256`으로 기록하며, 엔진 실행 전에 SHA를 출력하고 실행 뒤에 다시 검증한다. 명령은 `forseti recordings live-reference`이며, Flink 게이트는 `--live-recording`, `--reference`, `--reference-sha256`, `--drop-cut`을 받는다. 컷 제거 음성 대조 3개(Flink, Oracle, 둘 다)는 모두 실패해야 하며, 자세한 내용은 `docs/FLINK-GATE.md`와 `docs/LIVE-LOOP.md`에 정리되어 있다.

```bash
java -jar cli/target/forseti.jar recordings live-reference fixtures/live-recordings/bridge-hold --registry fixtures/live/registry --out build/live-reference/reference.json
```

## 픽스처와 출처

`fixtures/registry.lock.json`에는 레지스트리 픽스처를 배포한 Bifrost·Tyr 커밋과 모든 픽스처 파일의 raw SHA-256이 고정되어 있고, `fixtures/upstream/manifest.json`에는 업스트림 번들의 Tyr 커밋과 다이제스트가 고정되어 있다. 레지스트리 픽스처는 Bifrost가 배포한 릴리스이며, forseti는 릴리스 리더로 이를 읽기만 하고 절대 수정하지 않는다. 시나리오 파일과 잠금 파일은 커밋되어 있다. smoke 레코딩 3개를 제외한 나머지 레코딩은 게이트 실행 시 deterministic 방식으로 만들고 잠금 파일과 바이트 단위로 대조한다.

## 버전 고정

Java 17 (CI: Temurin 17.0.21+9), Python 3.13 (CI: 3.13.18), Jackson 2.17.2, java-json-canonicalization 1.1, Python rfc8785 0.1.4, jsonschema 4.26.0. 모든 하네스 실행은 시드, 픽스처 다이제스트, 고정 버전, JCS 라이브러리 버전, 오프셋 범위를 `run.json`에 기록한다. 모든 게이트 리포트에는 매니페스트 다이제스트, 샤드 계획 다이제스트, 고정 버전이 기록된다.

## 3단계 완료 게이트

딜리버리 3단계는 main에서 게이트 샤드 6개와 집계가 모두 `assertions run 82 / expected 82`로 끝나고, 그 집계 리포트를 바탕으로 CLI에서 기준 세대와 리플레이 세대를 승격하며, 네거티브 컨트롤 8개가 각각 의도한 어설션을 실패시켰을 때 완료된다. 컨트롤러가 이 명령들을 실행하고 로그를 보관한다.

## 코어 게이트의 범위

코어 게이트에서는 엔진과 무관한 의미론, 즉 귀속, 연쇄 전파(cascade), 정정, 세대, 이벤트 시각 리플레이를 매 컷마다 오라클과 비교해 입증한다. 엔진 네이티브 이벤트 시각, 복구, 정확히 한 번(exactly-once) 전달, 브로커 보존(retention), 트랜잭션 가시성, 격리, 브리지 분류, 엔진 적격성은 딜리버리 5단계부터 8단계까지의 엔진 게이트에서 입증하며, Flink에서는 `forseti gate --engine flink`와 `forseti requirements --engine flink`(6단계)로 입증한다.
