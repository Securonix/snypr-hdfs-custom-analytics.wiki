- Understand the Sample Code
- Write your own anallytics
- Build & Compile


The HDFSCustomExecutor class provides an example to assist you to write a Spark Application that can be launched within the SNYPR cluster to enable users to write their own analytics. The HDFSCustomExecutor class executes custom queries and detects violations from events stored in HDFS. The violations are published to the violation topic for downstream risk scoring. 

Perform the following steps:

1. Specify the package:
``` 
package com.snypr.hdfscustomanalytics;

```
2. Import the following:
```
import com.securonix.application.hadoop.HadoopConfigUtil;
import com.securonix.kafkaclient.producers.EEOProducer;
import com.securonix.snyper.config.beans.HadoopConfigBean;
import java.util.Map;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import com.securonix.application.hibernate.tables.PolicyMaster;
import com.securonix.hadoop.util.SnyperUtil;
import com.securonix.kafkaclient.producers.KafkaProducerFactory;
import com.securonix.snyper.config.beans.KafkaConfigBean;
import com.securonix.snyper.policyengine.PolicyUtil;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Properties;
import java.util.Set;
   ```
3. Specify the class:
```
 public class HDFSCustomExecutor {

    public static HadoopConfigBean hcb;
    public static EEOProducer eeoProducer;
    public static String violationTopic;

    private final static Logger LOGGER = LogManager.getLogger();

    public static PolicyMaster policy;

    /**
     * Entry point for the job, expect policy Id
     *
     * @param args Arguments passed to the main method by the Spark Submit
     * @throws java.lang.Exception
     * @author ManishKumar
     * @version 1.0
     * @since 2017-03-31
     */
    public static void main(String args[]) throws Exception {
```
4. Extract Arguments passed to the Main Method:
   final Map<String, String> argumentsMap = SnyperUtil.extractArguments(args);

   if (!argumentsMap.containsKey("-pId")) {

   System.err.println("\nERROR: Insufficient input, policy Id is mandatory!");
   System.err.println("\nMandatory:");
   System.err.println("\t-pId\t\tPolicy Id");
   System.err.println("Optional:");

   System.err.println();
   System.exit(-1);
        }
5. Read Hadoop settings from the SNYPR database. 
   _Note: This contains all the connection details for the various Hadoop components, including Kafka and HBase. 
    If the Hadoop settings are not available, the Spark job will fail to start up._
   hcb = HadoopConfigUtil.getHadoopConfiguration();
   if (hcb == null) {
        System.err.println("Unable to obtain Hadoop configuration\n");
        System.exit(1);
    }

6. Extract Kafka connection details.
   _Note: If the Kafka settings are not available, the Spark job will fail to start up._
   KafkaConfigBean kafkaConfigBean = hcb.getKafkaConfigBean();
        if (kafkaConfigBean == null) {
            System.err.println("\nERROR: Unable to obtain Kafka configuration\n");
            System.exit(-1);
        }

7. Extract the Violation Topic from the Kafka Connection Details.
   final Set<String> topicsSet = new HashSet<>(Arrays.asList(kafkaConfigBean.getViolationTopic().split(",")));
   violationTopic = topicsSet.iterator().next();
        LOGGER.debug("Violation topic- {}", violationTopic);

8. Get the PolicyID from the VM arguments of the job's run script. 
  _ Note: If the policy ID is not available, the Spark job will fail to start up. _
   long policyId = 0;
   try {
   policyId = Integer.parseInt(argumentsMap.get("-pId"));
   } catch (NumberFormatException ex) {
       System.err.println("Unable to parse policy Id\n");
       System.exit(1);
        }

   policy = PolicyUtil.getPolicy(policyId);
   if (policy == null) {
       System.err.println("Unable to obtain policy configuration for Id:" + policyId);
       System.exit(-1);
        }

   Properties props = new Properties();
   props.put("source", HadoopConfigBean.KAFKA_SOURCE.CLUSTER);

9. Get the Kafka Publisher to publish data into the Violation Topic:
   eeoProducer = (EEOProducer) KafkaProducerFactory.INSTANCE.getProducer(KafkaProducerFactory.TYPE_OF_MESSAGE.EEO, 
   kafkaConfigBean, props);
10.Start processing for custom analytics: 
   HDFSCustomUtil.executeCustomPolicy(policy);
       }
    }