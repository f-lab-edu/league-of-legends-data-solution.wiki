# 1. 프로젝트 개요
<p align="center">
  <img src="https://cmsassets.rgpub.io/sanity/images/dsfx7636/news/9eb028de391e65072d06e77f06d0955f66b9fa2c-736x316.png?auto=format&fit=fill&q=80&w=625" alt="Example Image" />
</p>

## League-of-legends-data-solution

### 프로젝트 설명

League of Legends와 같은 인기 게임을 운영할 수 있도록 데이터 비즈니스 목적에 맞춘 데이터 솔루션을 제공합니다. 

이 솔루션의 주요 목표는 데이터를 분석하여 유의미한 인사이트를 도출하고, 게임 내 밸런스를 유지하며 패치를 효율적으로 진행하는 것입니다. 또한, 불법 프로그램을 구별할 수 있는 이상 탐지 모델을 지속적으로 학습시켜 정확도를 향상시키는 데 집중하고 있습니다.

실시간으로 진행되는 수많은 게임 속 플레이어 데이터가 지속적으로 생성되며, 이를 수집, 저장, 변환하고 최종적으로 서빙하는 "데이터 엔지니어링 수명 주기"를 통해 데이터의 가치가 극대화됩니다. 이러한 데이터 솔루션은 게임의 품질 향상뿐만 아니라, 플레이어 경험을 개선하는 데에도 중요한 역할을 합니다.

### 기술 스택

#### AWS Clolud Service
  - AWS S3
  - AWS Athena
  - AWS EMR
  - AWS Glue
  - AWS QuickSight

#### Data Processing Tools
- Apache Kafka
- Apache Spark
- Apache Airflow
- Prometheus
- Grafana
- Zeppelin
- Jupyter Hub
- Data Hub

#### Programming Languages
- Python
- Java  - Player Log API
 
# 2. 데이터 아키텍처
![전체_아키텍처](https://github.com/user-attachments/assets/7c574f98-c18d-4dda-aa5a-b54f62968a45)

위 데이터 아키텍처는 크게 가지 주요 역할을 수행합니다.

1. Data Engineering Lifecycle : 데이터의 수집, 저장, 처리, 제공을 관리하여 데이터의 가치를 제공합니다.
2. Kafka Lag Monitoring : Kafka Lag의 상태를 지속적으로 모니터링하고, Kafka Cluster의 상태를 유추할 수 있도록 합니다.
3. Data Discovery Platform : 사용자가 데이터를 탐색하고 이해할 수 있도록 지원합니다.

## 2.1 Data Engineering Lifecycle

### 데이터 생성
![image](https://github.com/user-attachments/assets/8a5d4f9e-4bb3-4bec-b518-423cc1b6a2ed)

플레이어 로그를 생성하는 API는 데이터가 생성되는 원본 출처입니다.

플레이어는 위와 같은 13가지의 필드를 포함하고 있습니다.

레코드당 약 400 Byte 크기를 가지고 있으며, 각 레코드는 Kafka Topic으로 메세지로 전송됩니다.

### 데이터 수집 및 처리 저장 또는 ETL

![image](https://github.com/user-attachments/assets/2538b2d1-9eee-463c-ac00-02f839c2c73f)

Spark는 Spark Streaming을 통해 Kafka 특정 Topic으로 들어오는 데이터를 스트림 처리를 합니다.

여기서 Lambda Architecture와 같이 Streaming Layer와 Batch Layer로 나눠서 운영합니다.

Streaming Layer부터 보겠습니다.

![image](https://github.com/user-attachments/assets/e87f5012-2168-4750-b4b2-dbb079b3a5f0)

Streaming Layer의 역할은 원본 데이터를 최대한 보존하는 것입니다. 

"최대한"이라는 표현을 사용한 이유는, 개인 식별 정보(PII)는 법적으로 저장할 수 없기 때문입니다. 만약 저장을 하게 되면 법적 문제가 발생할 수 있으므로, PII 정보는 익명화 또는 가명화 과정을 거친 후에 저장합니다.

또한 이상 탐지 모델을 적용 해 발생 된 플레이어의 로그가 정상적인 움직임과 비정상적인 움직임을 구별 해 불법 프로그램을 사용하는 "의심" 사용자를 예측을 수행합니다.

그렇기 떄문에 원본 데이터와 수집 데이터의 데이터 구조는 다음과 같이 다르게 구성되어 있습니다.

좌 : 원본 데이터 우 : 수집 데이터

![image](https://github.com/user-attachments/assets/224e3a07-6870-47bd-a499-8d156cd98e01)

IP는 삭제하고, 계정 이름은 SHA-256 해시 알고리즘을 적용 해 가명화를 진행했습니다. 또한 모델의 의심 사용자를 예측하는 prediction 필드가 추가되었습니다.

해당 로그를 다음과 같은 테이블로 구성합니다.

![image](https://github.com/user-attachments/assets/a97b72de-9bc4-408d-a558-0b7f1f2e63a8)

playerlogs는 처리 된 수집 데이터를 저장하는 테이블이고 invalid_data는 데이터 유효성 검사에 실패한 데이터가 저장되는 테이블 입니다.

두가지 모두 Table Format은 Delta Lake이며 create_room_date를 기준으로 Partitions 합니다. 이 과정은 모두 Bronze Layer에 속합니다.

테이블은 AWS Glue를 통해 관리됩니다.

----

다음 Batch Layer를 보겠습니다.

![image](https://github.com/user-attachments/assets/b7428264-73ab-4e88-9506-df4a5413b431)

총 3가지의 역할을 수행합니다.

1. Silver Layer
2. Gold Layer
3. ML Pipeline

먼저, Silver Layer의 역할은 Bronze Layer의 데이터를 조인 및 전처리를 통해 분석 및 학습에 사용 할 수 있는 데이터를 저장합니다.

![image](https://github.com/user-attachments/assets/df4fb946-fd25-4500-99d2-3e3b4b5c25e3)

분석용 테이블과 학습용 테이블로 구성됩니다. 데이터 분석가 또는 데이터 과학자는 이 데이터를 통해 분석 및 인사이트를 도출하고 새로운 테이블을 생성하거나 학습에 대한 여러 케이스를 사용 할 수 있도록 합니다.

다음은 Gold Layer로, 역할은 최종적으로 분석에 사용 될 데이터를 저장합니다.

![image](https://github.com/user-attachments/assets/b1786002-cfc2-4b4b-ac3a-ed324fc850a7)

분석에 사용 될 정보를 테이블로 저장하고 관리합니다.

다음은 ML Pipeline입니다.

![image](https://github.com/user-attachments/assets/8b4eed38-0872-4057-95f0-e5304263b0f5)

학습 테이블로 데이터를 읽고, K-Means 클러스터링으로 이상 탐지를 분류합니다. 학습이 완료 된 모델은 저장 후 추후에 사용할 수 있도록 합니다.

그 후 Streaming Layer와 동일하게 테이블을 AWS Glue로 관리합니다.

Streaming Layer와 다르게 Batch Layer는 Airflow로 스케줄링 해 효율적으로 운영을 지원하고 있습니다.

Silve Layer와 Gold Layer는 하루를 기준으로 실행이 되고, ML Pipeline은 한달을 기준으로 실행됩니다.

## 데이터 서빙

![image](https://github.com/user-attachments/assets/6435b9ae-b409-425d-98f4-4e4d08a861ca)

데이터 처리가 완료 된 데이터를 활용할 수 있도록 데이터 소비자가 선호하는 노트북 환경 두가지를 제공 해 생산성과 효율성을 향상시켰습니다.

데이터 분석가 또는 데이터 과학자 그외는 선호하는 노트북 환경을 사용 할 수 있습니다

또한 코드에 익숙하지 않는 비전문적인 그룹, 즉 C-Level 또는 소비자들에게 클릭으로 손 쉬운 시각화를 지원 할 수 있도록 AWS QucikSight를 사용 해 지원하고 있습니다.

<img src="https://github.com/user-attachments/assets/c8af881c-8e39-4bd5-8e4a-2a55f92301d8" alt="퀵사이트" width="700"/>

## Kafka Lag Monitoring

Kafka Lag는 운영 단계에서 중요한 지표로 사용됩니다.

Lag를 통해, 해당 토픽에 대한 파이프라인과 연계되어 있는 프로듀서와 컨슈머 상태를 유추할 수 있습니다.

<img src="https://github.com/user-attachments/assets/4dc6a621-b757-4026-8439-fb8ec5302472" alt="모니터링_시스템_100명" width="700"/>

| Message in per second| Message in per minute | Lag by Consumer Group |Message consume per minute|
| ------------- | ------------- |------------|-----------|
| 10~ 11.6  | 500 ~  657 | 5 ~ 23| 580 ~ 667|


<img src="https://github.com/user-attachments/assets/4337195c-b62e-4608-acdb-4bed3a5728ed" alt="모니터링_시스템_500명" width="700"/>

| Message in per second| Message in per minute | Lag by Consumer Group |Message consume per minute|
| ------------- | ------------- |------------|-----------|
| 25 ~ 30  | 1.5k ~ 1.7k | 30 ~ 48 | 1.64k|


## Data Hub (DDP:Data Discovery Platform)

### 메인화면
<img src="https://github.com/user-attachments/assets/6e0f6604-aec5-406b-b124-cc4770f55b26" alt="메인" width="500"/>


### DB
<img src="https://github.com/user-attachments/assets/bacb1a4c-58e7-44ac-be36-16ccd8badcd2" alt="화면1" width="700"/>
### 테이블
<img src="https://github.com/user-attachments/assets/dcde7c04-2721-4892-a83b-48313655f4c3" alt="화면2" width="700"/>

# 3. 시작하기

 ## 조건
 - [X] AWS EMR을 최소 다음과 같이 구성해야 합니다
      - [X] Spark
      - [X] Hadoop
      - [X] JupyterHub
      - [X] Zeppelin
 - [X] AWS QuickSight와 Athena 서비스를 이용합니다.
 - [X] Kafka 클러스터 또는 단일서버가 존재해야 합니다.
 - [ ] Terraform로 코드 인프라로 관리 합니다.
 - [X] Airflow가 구성되어 있습니다.
 - [ ] Kafka Lag Monitering을 구축합니다.
 - [ ] Data Hub를 사용합니다.

체크 항목은 필수 조건을 의미합니다.
       
## 사용

 **Terraform**
----
1. emr-cluster.tf가 있는 디렉토리에서
> Terraform plan

> Terraform apply

**API**
----
1. 플레이어의 데이터를 생성하는 API를 실행합니다.
  > java -jar .\LoL_PlyerEventGenertor-1.0-SNAPSHOT.jar Player IP:Port

**Player** - 플레이어의 수를 지정합니다. <br>
**IP:Port** - Kafka Broker의 IP와 Port

**Kafka**
----
1. Kafka Topic을 생성합니다.
> kafka-topics --create --topic TOPIC --bootstrap-server KAFKA_IP:PORT

2. Kafka Topic에 데이터가 들어오는 지 확인합니다.
> kafka-console-consumer --topic TOPIC --bootstrap-server KAFKA_IP:PORT

**AWS EMR 프라이머리에서**
----

> spark-submit  \
--master yarn \
--deploy-mode cluster \
--conf spark.kafka.bootstrap.servers="IP:Port" \
--conf spark.kafka.topic="Topic" \ <br>
--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0,org.apache.spark:spark-streaming-kafka-0-10_2.12:3.3.0 \ 
./spark_streaming_kafka_to_s3.py

1. API를 실행합니다.
2. Kafka로 플레이어의 데이터가 전송되는지 확인합니다.
3.  AWS EMR에서 spark_streaming_kafka_to_s3.py를 제출합니다.


### 4. 결과

1. 개인 식별 정보(PII)와 같은 데이터를 저장하지 않습니다. 개인 정보를 저장하면 [개인 정보 보호법](https://casenote.kr/%EB%B2%95%EB%A0%B9/%EA%B0%9C%EC%9D%B8%EC%A0%95%EB%B3%B4_%EB%B3%B4%ED%98%B8%EB%B2%95/%EC%A0%9C24%EC%A1%B0) 법률 위반문제가 발생할 수 있습니다. 계정명과 IP 정보는 PII 중 민감하지 않는 PII에 속하지만 분석 및 학습에 사용하지 않는다면 위험성을 감수하면서 저장할 이유는 없다고 판단했습니다.
2. 데이터 소비자가 SQL과 Python 중 선택할 수 있는 환경을 제공합니다. 이로써 데이터 소비자는 적합한 환경을 기반으로 분석하거나 모델을 개발할 수 있습니다.
3. OLAP인 AWS Athena를 활용해 쿼리를 통해 대용량의 데이터를 가져올 수 있습니다.
4. 전처리를 거친 데이터를 통해 다양한 목적으로 재사용 가능합니다.
5. **비전문적 데이터 소비자도 쉽게 분석된 데이터를 시각적으로 제공하며, 의사결정을 할 수 있도록 지원합니다.**
6. **Terraform을 사용하여 AWS EMR 클러스터 인프라를 코드로 관리하고 추적합니다.**
7. **Spark Batch 작업을 Airflow로 워커 플로워를 관리합니다.**


### 5.성능 지표

##### 플레이어가 100명일 때
![모니터링_시스템_100명](https://github.com/user-attachments/assets/4dc6a621-b757-4026-8439-fb8ec5302472)### 
| Message in per second| Message in per minute | Lag by Consumer Group |Message consume per minute|
| ------------- | ------------- |------------|-----------|
| 10~ 11.6  | 500 ~  657 | 5 ~ 23| 580 ~ 667|

<h3>Yarn</h3>
리소스 매니저는 스파크 어플리케이션에게 7G의 메모리와 vCPU 2개를 할당하였고 약 5분간 3,178개의 데이터를 수집하고 총 5개의 배치를 생성했습니다.
각 배치의 평균 시간은 0.78ms로 처리하고 있으며 Batch Duration은 실행 초기를 제외하면 안정적으로 1,095~2,190ms를 유지하고 있습니다.
이로써 100명을 기준으로 Yarn 클러스터는 안정적으로 스트리밍을 유지하고 있습니다.



##### 플레이어가 500명일 때
![모니터링_시스템_100명](https://github.com/user-attachments/assets/4dc6a621-b757-4026-8439-fb8ec5302472)
| Message in per second| Message in per minute | Lag by Consumer Group |Message consume per minute|
| ------------- | ------------- |------------|-----------|
| 25 ~ 30  | 1.5k ~ 1.7k | 30 ~ 48 | 1.64k|

<h3>Yarn</h3>
Yarn은 해당 어플리케이션의 모든 리소스를 할당했습니다. 하나의 클러스터에서 하나의 어플리케이션이 모든 자원을 할당 받는 상황은 좋지 않은 상황이라고 판단하고 있습니다. 할당된 자원을 온전히 사용하고 있는지 확인하고, 잘 사용하고 있다면 새로운 노드를 추가하거나, 온전히 사용하지 않는다면 리소스를 제한하는 방식의 유연한 운영 방식이 필요하다고 생각합니다. <br>

관련 PR : https://github.com/f-lab-edu/league-of-legends-data-solution/pull/30

### 6. 스케줄링
![airflow_후](https://github.com/user-attachments/assets/300935e1-8bf8-4f0f-bf13-52243c792e86)

_Dag를 실행 하는 logical_date를 기준으로 데이터를 Silver Layer와 Gold Layer의 Batch 처리를 수행합니다._


### 6. 변경 사항

- [1.3.0](https://github.com/orgs/f-lab-edu/projects/284)
- [1.2.0](https://github.com/orgs/f-lab-edu/projects/270)
- [1.1.0](https://github.com/orgs/f-lab-edu/projects/263)
- [1.0.0](https://github.com/orgs/f-lab-edu/projects/249)

#### 출처
league of legend_logo : https://www.leagueoflegends.com/en-us/