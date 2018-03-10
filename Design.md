# Design Specifications
SNYPR is architected as a very open and modular platform built on Hadoop. This open architecture allows for additional modules to be plugged to interact with various components used by SNYPR.

The Data Ingestion & Analytics flow is given below:

INGESTER >> KAFKA (RAW EVENTS) >> Enrichment Spark App >> KAFKA (ENRICHED EVENTS) >> IEE Spark App >> KAFKA (Tier-2 Topic) >> AEE/Behavior Analytics >> Kafka (Violations Topic) >> HDFS (Violations)

## Batched Analytics:
The Events & Violations are stored in HDFS in Parquet format and can be accessed using Hive/Impala queries. Any custom analytics can be written on this data and violations can be published to the Violation Topic

## Realtime Streaming Analytics:
The Enriched events are available in the Enriched Topic and the Violation events are available in the Violation Topic. Streaming Spark applications can be written to consume this data and perform realtime streaming analytics.

## Design Specs:
The snypr-hdfs-custom-analytics Custom Analytics Spark Job is launched within YARN and does the following:
* Reads the properties from the customanalyzer.properties file (PolicyId for existing Policy or Details for new policy creation)
* Reads the hadoop configuration for Kafka, HBase & HDFS from configxml table within MySQL
* Queries activities/violations in HDFS using Impala/Hive using specified query
* Sets violations and violation information
* Sends violations to the Violation topic for downstream risk scoring and threat models


![batch Analytics Design](https://github.com/Securonix/snypr-hdfs-custom-analytics/blob/master/images/BatchedAnalytics.png)