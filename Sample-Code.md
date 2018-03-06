# HDFS Custom Spark Analyzer for SNYPR
The HDFS Custom Spark Analyzer for SNYPR allows you to write a custom Spark job to analyze events and detect violations. The violations results then appear on the SNYPR Security Command Center so you can detect, react, and respond to threats unique to your organization. 

Use the following sample code to write your own Spark app for SNYPR. 

## HDFSCustomExecutor class
The HDFSCustomExecutor class provides an example to assist you to write a Spark Application that can be launched within the SNYPR cluster to enable users to write their own analytics. The HDFSCustomExecutor class executes custom queries and detects violations from events stored in HDFS. The violations are published to the violation topic for downstream risk scoring. 

Use the following sample code to writer your own HDFSCustomExecutor class: 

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
```
        if (!argumentsMap.containsKey("-pId")) {

            System.err.println("\nERROR: Insufficient input, policy Id is mandatory!");
            System.err.println("\nMandatory:");
            System.err.println("\t-pId\t\tPolicy Id");
            System.err.println("Optional:");

            System.err.println();
            System.exit(-1);
        }
```
5. Read Hadoop settings from the SNYPR database. 
   *Note: This contains all the connection details for the various Hadoop components, including Kafka and HBase. 
    If the Hadoop settings are not available, the Spark job will fail to start up.*
```
   hcb = HadoopConfigUtil.getHadoopConfiguration();
        if (hcb == null) {
            System.err.println("Unable to obtain Hadoop configuration\n");
            System.exit(1);
        }
```
6. Extract Kafka connection details.
  *Note: If the Kafka settings are not available, the Spark job will fail to start up.*
```
  KafkaConfigBean kafkaConfigBean = hcb.getKafkaConfigBean();
        if (kafkaConfigBean == null) {
            System.err.println("\nERROR: Unable to obtain Kafka configuration\n");
            System.exit(-1);
        }
```
7. Extract the Violation Topic from the Kafka Connection Details.
```
      final Set<String> topicsSet = new HashSet<>(Arrays.asList(kafkaConfigBean.getViolationTopic().split(",")));
      violationTopic = topicsSet.iterator().next();
      LOGGER.debug("Violation topic- {}", violationTopic);
```
8. Get the PolicyID from the VM arguments of the job's run script. 
  *Note: If the policy ID is not available, the Spark job will fail to start up.*
```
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
```
9. Get the Kafka Publisher to publish data into the Violation Topic:
```
    eeoProducer = (EEOProducer)KafkaProducerFactory.INSTANCE.getProducer(KafkaProducerFactory.TYPE_OF_MESSAGE.EEO, 
    kafkaConfigBean, props);
```
10.Start processing for custom analytics: 
```
HDFSCustomUtil.executeCustomPolicy(policy);
    }

}
```
## HDFSCustomUtil Class
The HDFSCustomUtil class executes custom queries and detects violations from events within HDFS. 

Use the following sample code to writer your own HDFSCustomExecutor class: 

1. Specify the package:
```
package com.snypr.hdfscustomanalytics;
```
2. Import the following: 
```
import com.securonix.application.hibernate.tables.PolicyMaster;
import com.securonix.application.impala.ImpalaDbUtil;
import com.securonix.application.policy.PolicyConstants;
import static com.securonix.application.policy.PolicyConstants.BATCH_SIZE;
import com.securonix.snyper.common.EnrichedEventObject;
import com.securonix.snyper.policy.beans.violations.Violation;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

```
3. Specify the class:
```
public class HDFSCustomUtil {

    private final static Logger LOGGER = LogManager.getLogger();
```
4. Use the violationList to collect all the violation data:
```
    private final static List<EnrichedEventObject> violationList = new ArrayList<>();
```
5. Use executeCustomPolicy method to execute custom queries on HDFS:
```
 * EEO object gets generated from HDFS records.Detected violations get publish into the Violation Topic.
     * @throws java.lang.Exception
     * @author ManishKumar
     * @version 1.0
     * @since 2017-03-31
     * @see <code>publish</code> in the <code>com.securonix.kafkaclient.producers.EEOProducer</code> module
     */

    public static void executeCustomPolicy(PolicyMaster policy) throws Exception {
```
6. Use the following statement to collect all the events that are detected as violations:
```
        List<HashMap<String, Object>> violationEvents = null;
```
7. Enter a violationQuery that is used to get violation entities: 
```
        final String violationQuery = "select accountname, year, month, dayofmonth, hour, minute from 
        securonixresource162incoming where transactionstring1='LOGON FAILED' group by accountname, year, month, 
        dayofmonth, hour, minute having count(accountname)>5";

        try {
```
8. Get violation entities from HDFS:
```
 violationEvents = ImpalaDbUtil.executeQuery(violationQuery);
        } catch (Exception ex) {
            LOGGER.error("Error getting results from HDFS ", ex);
        }

        if (violationEvents != null && !violationEvents.isEmpty()) {

            for (HashMap<String, Object> violationEvent : violationEvents) {

                String account = (String) violationEvent.get("accountname");
                String year = (String) violationEvent.get("year");
                String month = (String) violationEvent.get("month");
                String day = (String) violationEvent.get("dayofmonth");
                String hour = (String) violationEvent.get("hour");
                String minute = (String) violationEvent.get("minute");

                String violationDetailQuery = "select * from securonixresource162incoming where accountname='" + account + "' and year=" + year + " and month=" + month + " and dayofmonth=" + day + " and hour =" + hour + " and minute=" + minute;

                LOGGER.debug("Query- {}", violationDetailQuery);
                try {
                    processHdfsQuery(violationDetailQuery);
                } catch (Exception ex) {
                    LOGGER.warn("Unable to replace value in {}", violationDetailQuery, ex);
                }

            }

        } else {
            LOGGER.info("No Violation found");
        }

    }
```
9. Use the following method to process the violation query:
```
public static void processHdfsQuery(final String query) {

        List<HashMap<String, Object>> events = null;
        long resultCount;
        int offset = 0;

        boolean recordsAvailable = true;
        while (recordsAvailable) {

            LOGGER.debug("Querying with Offset:{} Max:{} Q:{} ..", offset, BATCH_SIZE, query);

            try {

                // Get all violations events
                events = ImpalaDbUtil.executeImapalaQuery(query, offset, BATCH_SIZE);
            } catch (Exception ex) {
                LOGGER.error("Error getting results from HDFS", ex);
            }

            if (events == null || events.isEmpty()) {
                LOGGER.warn("No response from HDFS!");
                recordsAvailable = false;

            } else {
                resultCount = events.size();
                LOGGER.debug("Total documents # {} Returned # {}", resultCount, events.size());

                // process hdfs details and collect violations data
                collectViolations(events.iterator());

                if (recordsAvailable = resultCount >= BATCH_SIZE) {
                    offset += BATCH_SIZE;
                } else {
                    LOGGER.debug("NO MORE RESULTS FROM HDFS!");
                }
            }
        }

    }
```
10. Use the following method to process HDFS data and generate/collect violations:
```
public static void collectViolations(final Iterator<HashMap<String, Object>> iterator) {

        LOGGER.debug("[Updating violations ..");

        // eeo object will have complete event details (along-with violations details) 
        EnrichedEventObject eeo;

        // violations : this will have violations details with-in eeo object 
        List<Violation> violations;
        Violation v;

        final Long policyId = HDFSCustomExecutor.policy.getId();
        final String policyName = HDFSCustomExecutor.policy.getName();

        final String violator = HDFSCustomExecutor.policy.getViolator();
        final long riskthreatid = HDFSCustomExecutor.policy.getRiskthreatid();
        final String threatname = HDFSCustomExecutor.policy.getThreatname();
        final long riskTypeId = HDFSCustomExecutor.policy.getRiskTypeId();
        final Integer categoryid = HDFSCustomExecutor.policy.getCategoryid();
        final String category = HDFSCustomExecutor.policy.getCategory();
        final double riskScore = PolicyConstants.CRITICALITY_MAP.get(HDFSCustomExecutor.policy.getCriticality());

        while (iterator.hasNext()) {

            eeo = new EnrichedEventObject();

            // populate eeo object with the help of HDFS details
            EEOUtil.populateEEO(iterator.next(), eeo);

            eeo.setViolations(violations = new ArrayList<>());
            violations.add(v = new Violation(policyId, policyName));

            v.setViolator(violator);
            v.setRiskThreatId(riskthreatid);
            v.setRiskThreatName(threatname);
            v.setRiskTypeId(riskTypeId);
            v.setCategoryId(categoryid);
            v.setCategory(category);
            v.setRiskScore(riskScore);

            // eeo object is added to violationList
            violationList.add(eeo);
        }

        if (!violationList.isEmpty()) {
            HDFSCustomExecutor.eeoProducer.publish(violationList, HDFSCustomExecutor.violationTopic);
            LOGGER.debug("Violations published # {}", violationList.size());
            violationList.clear();
        }
    }

}
```