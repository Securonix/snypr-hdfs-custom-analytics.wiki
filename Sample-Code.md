# SNYPR-HDFS-Custom-Analytics Spark Application for SNYPR
The SNYPR HDFS Custom Analytics spark application is a sample code to demonstrate how a spark application must be written to analyze events and detect violations. The violations then appear on the SNYPR Security Command Center so you can  respond to threats unique to your organization. 

## CODE FLOW:
```
com.securonix.customanalyzer
	|
	|__CustomAnalyzerSparkJob.Main
             |
             |_CustomAnalyzerHelper.createPolicy
		|
		|__CustomAnalyzer1.formQueries
			|
			|_QueryProcessor.process
                             |
                             |_QueryProcessor.publishViolations
```

### CustomAnalyzerSparkJob.Main: 
* Reads configurations for Kafka / HBase / HDFS <br>
* Reads Policy information from the customanalyzer.properties file <br>
* Calls the CustomAnalyzerHelper.createPolicy method to create new Policy if needed
* Instantiates the Spark RDD and calls the CustomAnalyzer1.formQueries method to query HDFS for list of violators
* Sets up executors to process queries in parallel to get violation events from HDFS

### CustomAnalyzerHelper.createPolicy: 
* Creates policy using values for policyName, functionality, categoryId,riskThreatName,criticality and violationEntity

### CustomAnalyzer1.formQueries: 
* Sets up the query to execute on HDFS to get list of violators matching criteria
* Puts all violators information in a list

### QueryProcessor.process
* Iterates through all violators and builds query to execute against HDFS to get events
* Runs queries against HDFS to get all events

### QueryProcessor.publishViolations
* Publishes all violation events to Violation Topic for risk scoring & building violation information

Use the following sample code to write your own Spark app for SNYPR. 

## CustomAnalyzerSparkJob Class
The CustomAnalyzerSparkJob class is the entry point for the SparkJob. In this class, the configurations are read from the SNYPR console for the Hadoop cluster. This includes connection details and information about HDFS and Kafka.

The main method in the CustomAnalyzerSparkJob class is called first when the SPARK application is launched. In this method, the properties for the policy is read from the customanalyzer.properties file.

Extracts hadoop configuration from the SNYPR Console database:
*Note: This contains all the connection details for the various Hadoop components, including Kafka and HBase. 
    If the Hadoop settings are not available, the Spark job will fail to start up.*
```
        final HadoopConfigBean hcb = HadoopConfigUtil.getHadoopConfiguration();
```
Next, the CustomAnalyzerSparkJob class reads read policy config from the properties file
Reads Hadoop settings from the SNYPR database:
   
```
final InputStream stream =  CustomAnalyzerSparkJob.class.getClassLoader().getResourceAsStream("customanalyzer.properties");
```
Extracts Policy information details:
  *Note: If you created a policy from the SNYPR console, you can only provide policyID else enter information for new policy in the customanalyzer.properties file*

```
  policy = PolicyUtil.getPolicy(policyId);
  policyName = props.getProperty("policyName");
  functionality = props.getProperty("functionality");
  riskThreatName = props.getProperty("riskThreatName");
  props.getProperty("violationEntity", "Activityaccount");
```
Create a new Policy using the properties
```
      policy = createPolicy(policyName, functionality, categoryId, riskThreatName, criticality, violator,         readViolationInfoProperties(props));
```
Determines which resourcegroupid's does the policy apply to. 
  *Note: If the policy ID is not available, the Spark job will fail to start up.*
```
 rgIds = getResourceGroupsForFunctionality(policy.getFunctionality());
```

The logic to determine violators is written in CustomAnalyzer1
*Note: To write your own Analytics, you can create a copy of customAnalyzer1 (example: customAnalyzer2) and call it  *
```
 return CustomAnalyzer1.formQueries(rgId);
```
If the customAnalyzer1.formMethod detects the metadata for the violation (violator, accountname,ipaddress, time), then we need to extract violation related events to send to the violation topic for further processing. This is done by calling the ap.process method from each executor.

```
persist.foreachPartition(iterator -> {
            // Initializes the Kafka producer to publish to Violation Topic
            final QueryProcessor ap = ((QueryWrapper) wrapper.getValue()).getProcessor(hcb, pm.getValue());
            // Iterate through list of queries and execute on each partition
            LOGGER.debug("New Partition:");

            iterator.forEachRemaining(query -> {
                // Execute query against HDFS using Impala

                LOGGER.debug("Query:{}", query);
                ap.process(query);
            });
        });
```
The code below written in QueryProcessor.process method sends the violations to violation topic
```
 // process hdfs details and collect violations data
                publishViolations(events.iterator());
```