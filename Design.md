# Design Specifications
The Custom Analytics Spark Job is launched within YARN and does the following:
* Reads the arguments passed to the spark job (PolicyId)
* Reads the hadoop configuration for Kafka, HBase & HDFS from configxml table within MySQL
* Queries activities/violations in HDFS using Impala/Hive using specified query
* Sets violations and violation information
* Sends violations to the Violation topic for downstream risk scoring and threat models


![batch Analytics Design](https://github.com/Securonix/snypr-hdfs-custom-analytics/blob/master/images/BatchedAnalytics.png)