```
import com.securonix.application.hadoop.HadoopConfigUtil;
import com.securonix.kafkaclient.producers.EEOProducer;
import com.securonix.snyper.config.beans.HadoopConfigBean;
import java.util.Map;
import org.apache.logging.log4j.LogManager;
```
```
public static PolicyMaster policy;
/*Entry point for the job, expect policy ID:
public static PolicyMaster policy;
/*Entry point for the job, expect policy ID:
	@param args Arguments passed to the main method by the Spark Submit
	@throws java.lang.Exception
	@author ManishKumar
	@version 1.0
	@since 2017-03-31*/
public static void main(String args[]) throws Exception {

```
**This is bold text** <br/>
*This text is italicized* <br/>
~~This was mistaken text~~ <br/>
**This text is _extremely_ important** <br/>
> Pardon my French <br/>
Use `git status` to list all new or modified files that haven't yet been committed.
This site was built using [GitHub Pages](https://pages.github.com/).
[Contribution guidelines for this project](docs/CONTRIBUTING.md)
- George Washington
- John Adams
- Thomas Jefferson
1. First list item
   - First nested list item
     - Second nested list item

```
package com.securonix.kafkaclient;

import static com.securonix.application.common.EventCompressor.compress;
import static com.securonix.kafkaclient.KafkaClient.ID_KEYS.DATASOURCE;
import static com.securonix.kafkaclient.KafkaClient.ID_KEYS.JOB_ID;
import static com.securonix.kafkaclient.KafkaClient.ID_KEYS.RESOURCE_GROUP_ID;
import static com.securonix.kafkaclient.KafkaClient.ID_KEYS.TENANT_ID;
import com.securonix.kafkaclient.beans.CountStats;
import static com.securonix.kafkaclient.beans.CountStatsConstants.SOURCE_PUBLISHER;
import com.securonix.kafkaclient.beans.Counter;
import com.securonix.kafkaclient.producers.CountsProducer;
import com.securonix.kafkaclient.producers.KafkaProducerFactory;
import com.securonix.lib.EDUtil;
import com.securonix.lib.FreemarkerUtil;
import com.securonix.snyper.config.beans.HadoopConfigBean;
import com.securonix.snyper.config.beans.HadoopConfigBean.KAFKA_SOURCE;
import com.securonix.snyper.config.beans.KafkaConfigBean;
import com.securonix.snyper.config.beans.SSLConfigBean;
import freemarker.template.TemplateException;
import java.io.BufferedWriter;
import java.io.FileNotFoundException;
import java.io.FileWriter;
import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.SslConfigs;

/**
 * Client to publish events to Kafka. Made singleton as we need a single
 * instance through out the application
 *
 * @author Securonix Inc.
 */
public enum KafkaClient {

    /**
     * Instance of KafkaClient
     */
    INSTANCE;

    /**
     * End of file flag
     */
    public static final String EOF = "EOF";
    /**
     * Beginning of file flag
     */
    public static final String BOF = "BOF";
    /**
     * Error flag
     */
    public static final String ERROR = "ERROR";
    /**
     * Control flag
     */
    public static final String CONTROL = "CONTROL";

    // INVALID EVENT ACTION FLAGS
    public static final int IEA_INGEST = 2;
    public static final int IEA_DROP = 1;
    public static final int IEA_SAVE = 0;

    private boolean kafkaPublishSucceed = true;

    public static enum COUNT_KEYS {
        EVENTS_PUBLISHED, EVENTS_PROCESSED, VIOLATIONS, AEE_VIOLATIONS, AEE_LS_VIOLATIONS, EVENTS_CORRELATED, EVENTS_VALID,
        EVENTS_INVALID, EVENTS_GEO_LOCATED, EVENTS_TPI_ENRICHED, EVENTS_INDEXED, EVENTS_INGESTED, EVENTS_RECEIVED,
        EVENTS_FILTERED_BY_ACTIONS, EVENTS_ACTIVE_LISTED, EVENTS_DROPPED,
        POLICY_ID, POLICY_THREAT, POLICY_CRITICALITY, EVENTS_IGNORED, TIER2_SUMMARY, AEE_INTERMEDIATE_VIOLATIONS,
        USERS_PUBLISHED, ACCESS_DATA_PUBLISHED, CUSTOM_VIOLATIONS
    }

    public static enum ID_KEYS {
        RESOURCE_GROUP_ID, JOB_ID, POLICY_ID, TENANT_ID, DATASOURCE
    }
    /**
     * Key for storing and retrieving Kafka configuration from the database
     * (configxml table)
     */
    public static final String KAFKA_CLIENT_CONFIG = "KAFKA_CLIENT_CONFIG";
    /**
     * Logger for the class
     */
    private final Logger LOGGER = LogManager.getLogger();
    /**
     * Kafka producer for publishing event to Kafka topic
     */
    private KafkaProducer<String, RawMessage> producer;
    /**
     * Topic to which the raw event would be sent
     */
    private String topic;
    /**
     * Flag set when the Kafka producer is initialized
     */
    private boolean initialized;
    /**
     * Error message
     */
    private String error;
    /**
     * Exception instance
     */
    private Exception exception;
    /**
     * Control topic
     */
    private String controlTopic;
    /**
     * Map to hold counts of events published
     */
    private final Map<String, Map<String, Counter>> EVENT_COUNTS = new ConcurrentHashMap<>();

    // constants for control flag
    public static final String CF_ORIGINATOR_INGESTER = "Ingester";
    public static final String CF_ORIGINATOR_IEE = "IEE";
    public static final String CF_ORIGINATOR_PROFILER = "Profiler";
    public static final String CF_ORIGINATOR_POLICY_ENGINE = "PolicyEngine";
    public static final String CF_ORIGINATOR_ACTIVITY_IMPORT = "ActivityImport";
    public static final String CF_ORIGINATOR_USER_IMPORT = "UserImport";
    public static final String CF_ORIGINATOR_SUMMARY = "Summary";
    public static final String CF_ORIGINATOR_SUMMARY_RG = "SummaryRG";
    public static final String CF_ORIGINATOR_TENANT = "Tenant";
    public static final String CF_ORIGINATOR_ADMIN_ACTION = "AdminAction";

    public static final String CF_ACTION_POLICY_ENABLED = "PolicyEnabled";
    public static final String CF_ACTION_POLICY_DISABLED = "PolicyDisabled";

    public static final String CF_ACTION_POLICY_UPDATED = "PolicyUpdated";
    public static final String CF_ACTION_POLICY_DELETED = "PolicyDeleted";
    public static final String CF_ACTION_POLICY_PAUSED = "PolicyPaused";

    public static final String CF_ACTION_FILTERS_UPDATED = "FiltersUpdated";
    public static final String CF_ACTION_MANUAL_CORRELATION_UPDATED = "ManualCorrelationUpdated";
    public static final String CF_ACTION_SUMMARY_UPDATED = "SummaryUpdated";
    public static final String CF_ACTION_SUMMARY_RG_UPDATED = "SummaryRGUpdated";
    public static final String CF_ACTION_ATTRIBUTE_MAPPING_CHANGED = "AttributeMappingChanged";
    public static final String CF_ACTION_CORRELATION_RULE_CHANGED = "CorrelationRuleChanged";
    public static final String CF_ACTION_CORRELATION_CACHE_UPDATED = "CorrelationCacheUpdated";
    public static final String CF_ACTION_TENANT_TIME_ZONE_UPDATED = "TenantTimeZoneUpdated";

    public static final String CF_ACTION_CORRELATION_RULES_ADDED = "CorrelationRulesAdded";
    public static final String CF_ACTION_CORRELATION_RULES_DELETED = "CorrelationRulesDeleted";
    public static final String CF_ACTION_CORRELATION_RULES_UPDATED = "CorrelationRulesUpdated";

    public static final String CF_ACTION_USERS_ADDED = "UsersAdded";
    public static final String CF_ACTION_USERS_DELETED = "UsersDeleted";
    public static final String CF_ACTION_USERS_UPDATED = "UsersUpdated";

    public static final String CF_ACTION_VIOLATIONS_ADDED_TO_PVD = "violationsAddedToPVD";
    public static final String CF_ACTION_KEY_UPDATED_IN_PVD = "keyUpdatedInPVD";
    public static final String CF_ACTION_ADMIN_FORCE_COLLECTION_ACTIVITY = "ForceCreateActivityCollection";
    public static final String CF_ACTION_ADMIN_FORCE_COLLECTION_VIOLATION = "ForceCreateViolationCollection";
    /**
     * Action to inform enrichment job to stop processing of raw events
     */
    public static final String CF_ACTION_DO_NOT_PARSE = "doNotParse";
    public static final String CF_ACTION_SUSPEND_PROCESSING = "suspendProcessing";
    public static final String CF_ACTION_RESUME_PROCESSING = "resumeProcessing";

    public static final String CF_ACTION_LOOKUP_UPDATED = "LookupUpdated";
    public static final String CF_ACTION_LOOKUP_DELETED = "LookupDeleted";

    public static final String CF_ACTION_WHITELIST_UPDATED = "WhitelistUpdated";

    private String compressionType;

    private final String host;

    private String failedEventsFolder;

    private boolean checkZookeeper = true;
    /**
     * To obtain date and use it as a key to maintain counts published per day,
     * used by Ingester
     */
    public static final DateTimeFormatter EPD_FORMATTER = DateTimeFormatter.ofPattern("YYYYMMdd");
    /**
     * Map to hold events published per day
     */
    public static final Map<String, Long> EVENTS_PUBLISHED_PER_DAY = new ConcurrentHashMap<>();

    private static final AtomicLong failedEventsSizeInBytes = new AtomicLong(0);

    private static long failedEventsSizeInBytesLimit = -1;
    private KafkaConfigBean kcb;

    public enum DSType {
        USERS, ACTIVITY, ACCESS
    }

    private KafkaClient() {

        String localhost = "N/A";
        try {
            localhost = InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException ex) {
            LOGGER.error("Error obtaining local host", ex);
        } finally {
            host = localhost;
        }

        LOGGER.debug("Host- {}", host);
    }

    public boolean initialize(final KafkaConfigBean kcb) {
        return initialize(kcb, true);
    }

    public boolean initialize(final KafkaConfigBean kcb, final boolean checkZookeeper) {
        return initialize(kcb, checkZookeeper, null);
    }

    /**
     * Initializes Kafka client by reading configuration information from the
     * database (configxml table)
     *
     * @param kcb Kafka configuration
     * @param checkZookeeper True if Zookeeper connectivity is to be verified
     * @param source Kafka source
     *
     * @return true if the Kafka client (producer) is initialized successfully
     */
    public boolean initialize(final KafkaConfigBean kcb, final boolean checkZookeeper, final KAFKA_SOURCE source) {

        LOGGER.debug("Initializing Kafka client .. {}", source);

        String sh;
        if (kcb != null) {
            this.kcb = kcb;

            LOGGER.debug("Brokers- {}", kcb.getBrokers());
            failedEventsFolder = kcb.getFailedEventsFolder();

            final Map<String, Object> variables = new HashMap<>();
            sh = kcb.getSh();
            if (sh != null && !sh.isEmpty()) {
                LOGGER.debug("SH is configured- {}", sh);
                variables.put("SECURONIX_HOME", sh);
                variables.put("INGESTER_HOME", sh);

                if (failedEventsFolder != null) {
                    try {
                        failedEventsFolder = FreemarkerUtil.getProcessedString(variables, failedEventsFolder);
                    } catch (TemplateException | IOException ex) {
                        LOGGER.warn("Error replacing SH", ex);
                    }
                }
            }
            LOGGER.debug("FEF:{}", failedEventsFolder);

            failedEventsSizeInBytesLimit = kcb.getMaxFailedEventsSizeInBytes();

            this.checkZookeeper = checkZookeeper;

            // check if brokers are up only when NOT on cloud
            if (checkZookeeper && KafkaUtil.getZkClient(kcb.getZookeeperConfigBean()) == null) {
                LOGGER.error("Unable to connect to broker/s- {}", kcb.getZookeeperConfigBean().getServers());
            } else {

                topic = kcb.getRawTopic();
                controlTopic = kcb.getControlTopic();

                LOGGER.debug("Topics: raw-{} control-{} counts-{}", topic, controlTopic, kcb.getCountsTopic());
                LOGGER.debug("Max message size- {}", kcb.getMaxMessageSize());
                LOGGER.debug("Compresion type- {}", kcb.getCompressionType());

                final Properties props = new Properties();

                props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
                props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, CustomAvroEncoder.class.getName());
                props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kcb.getBrokers());
                props.put(ProducerConfig.LINGER_MS_CONFIG, kcb.getLingerMs());

                if (kcb.getMaxMessageSize() > 0) {
                    props.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, "" + kcb.getMaxMessageSize());
                }

                LOGGER.debug("AuthType:{} SOURCE:{}", kcb.getAuthType(), source);
                String password;
                if (kcb.getAuthType() == HadoopConfigBean.AUTHENTICATION_TYPE.SSL && source != null) {
                    final SSLConfigBean sslConfig = kcb.getClientSslConfig(source);
                    if (sslConfig != null && sslConfig.isConfigured()) {

                        LOGGER.info("Client - SSL enabled!");
                        props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "SSL");

                        String location = sslConfig.getTruststoreLocation();
                        if (sh != null && !sh.isEmpty()) {
                            try {
                                location = FreemarkerUtil.getProcessedString(variables, location);
                            } catch (TemplateException | IOException ex) {
                                LOGGER.warn("Error replacing SH", ex);
                            }
                        }
                        props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, location);

                        password = sslConfig.getTruststorePassword();
                        try {
                            password = EDUtil.decrypt(password);
                        } catch (Exception ex) {
                            LOGGER.warn("Error decrypting truststore password, continuing ..");
                        }
                        props.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, password);

                        location = sslConfig.getKeystoreLocation();
                        if (sh != null && !sh.isEmpty()) {
                            try {
                                location = FreemarkerUtil.getProcessedString(variables, location);
                            } catch (TemplateException | IOException ex) {
                                LOGGER.warn("Error replacing SH", ex);
                            }
                        }
                        props.put(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, location);

                        password = sslConfig.getKeystorePassword();
                        try {
                            password = EDUtil.decrypt(password);
                        } catch (Exception ex) {
                            LOGGER.warn("Error decrypting keystore password, continuing ..");
                        }
                        props.put(SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, password);

                        password = sslConfig.getKeyPassword();
                        try {
                            password = EDUtil.decrypt(password);
                        } catch (Exception ex) {
                            LOGGER.warn("Error decrypting key password, continuing ..");
                        }
                        props.put(SslConfigs.SSL_KEY_PASSWORD_CONFIG, password);
                    }
                }

                if (kcb.getBatchSize() > 0) {
                    props.put(ProducerConfig.BATCH_SIZE_CONFIG, kcb.getBatchSize() + "");
                }

                if (kcb.getMaxMessageSize() > 0) {
                    //https://securonix.atlassian.net/browse/SNYP-787
                    if (kcb.getMaxMessageSize() > Integer.MAX_VALUE) {
                        //Default to Integer Maximum , kafka wont handle more than this
                        kcb.setMaxMessageSize(Integer.MAX_VALUE);
                    }
                    //END SNYP-787

                    props.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, "" + kcb.getMaxMessageSize());
                }

                props.put(ProducerConfig.CLIENT_ID_CONFIG, host);

                compressionType = kcb.getCompressionType();

                // initialize the Kafka producer
                try {
                    producer = new KafkaProducer(props);
                    initialized = true;
                    LOGGER.info("Kafka client initialized .. raw topic- {}", topic);

                    // keep it ready
                    EVENT_COUNTS.put(COUNT_KEYS.EVENTS_PUBLISHED.name(), new HashMap<>());
                    EVENT_COUNTS.put(COUNT_KEYS.USERS_PUBLISHED.name(), new HashMap<>());
                    EVENT_COUNTS.put(COUNT_KEYS.ACCESS_DATA_PUBLISHED.name(), new HashMap<>());

                } catch (Exception ex) {
                    LOGGER.error(error = "Error initializing Kafka client", ex);
                    exception = ex;
                }
            }

        } else {
            LOGGER.warn(error = "Configuration is not available!");
        }

        if (initialized) {

            final Timer timer = new Timer();

            final Properties props = new Properties();
            props.put("checkZookeeper", checkZookeeper + "");
            if (source != null) {
                props.put("source", source);
            }

            final CountsProducer countsProducer = (CountsProducer) KafkaProducerFactory.INSTANCE.getProducer(KafkaProducerFactory.TYPE_OF_MESSAGE.COUNTS, kcb, props);

            timer.scheduleAtFixedRate(new TimerTask() {

                @Override
                public void run() {

                    synchronized (EVENT_COUNTS) {
                        final CountStats cs = new CountStats();
                        cs.setTime(System.currentTimeMillis());

                        cs.setSource(SOURCE_PUBLISHER);
                        cs.setCounts(EVENT_COUNTS);

                        final Map<String, Map<String, Counter>> counts = cs.getCounts();
                        if (counts == null || counts.isEmpty()
                                || (counts.get(COUNT_KEYS.EVENTS_PUBLISHED.name()).isEmpty()
                                && counts.get(COUNT_KEYS.USERS_PUBLISHED.name()).isEmpty()
                                && counts.get(COUNT_KEYS.ACCESS_DATA_PUBLISHED.name()).isEmpty())) {
//                            LOGGER.debug("Nothing published yet!");
                        } else {
                            countsProducer.publish(cs);

                            LOGGER.debug("COUNTS publised! {}:{}", cs.getSource(), cs.getTime());

                            counts.entrySet().forEach(entry -> {
                                final String key = entry.getKey();
                                Map<String, Counter> value = entry.getValue();
                                value.entrySet().forEach(e -> {
                                    Counter c = e.getValue();
                                    LOGGER.debug("--- {} : {}={}", key, e.getKey(), c.getCount());
                                    Map<String, String> ids = c.getIds();
                                    ids.entrySet().forEach(id -> {
                                        LOGGER.debug("----- {}:{}", id.getKey(), id.getValue());
                                    });
                                });

                                value.clear();
                            });
                        }
                    }
                }
            }, 0L, TimeUnit.SECONDS.toMillis(5));
            LOGGER.debug("Timer started to publish counts to {}", kcb.getCountsTopic());
        }

        return initialized;
    }

    /**
     * Refreshes Kafka producer. To be called if the Kafka configuration is
     * changed at runtime
     *
     * @param kcc Kafka configuration
     */
    public void refresh(final KafkaConfigBean kcc) {
        close();
        initialize(kcc);
    }

    /**
     * Closes Kafka connection
     */
    public void close() {
        if (producer != null) {
            producer.close();
        }

    }

    /**
     * Publishes control message (flag) to control topic
     *
     * @param resourceGroupId Resource group / policy Id
     * @param originator Module / originator
     * @param flag Flag to send
     */
    public void publishControlFlag(final long resourceGroupId, final String originator, final String flag) {

        LOGGER.info("Sending control flag - O:{} F:{} Id:{}", originator, flag, resourceGroupId);

        if (producer != null) {
            new Thread() {
                @Override
                public void run() {
                    final RawMessage rm = new RawMessage();
                    rm.setJobStartTime(System.currentTimeMillis());
                    rm.setResourcegroupid(resourceGroupId);
                    rm.setMessage(originator + "|" + flag);
                    rm.setCompressionType("none");
                    producer.send(new ProducerRecord(controlTopic, (String) null, rm));
                }
            }.start();

        } else {
            LOGGER.warn("Control producer not initialized, control flag not sent!");
        }
    }

    public void publishControlFlag(final long resourceGroupId, final String originator, final String flag, final byte[] bytes) {

        LOGGER.info("Sending control flag - O:{} F:{} Id:{} Bytes # {}", originator, flag, resourceGroupId, bytes.length);

        if (producer != null) {

            new Thread() {
                @Override
                public void run() {
                    final RawMessage rm = new RawMessage();
                    rm.setMessages(bytes);
                    rm.setCompressed(true);
                    rm.setCompressionType(compressionType);
                    rm.setJobStartTime(System.currentTimeMillis());
                    rm.setResourcegroupid(resourceGroupId);
                    rm.setMessage(originator + "|" + flag);
                    producer.send(new ProducerRecord(controlTopic, (String) null, rm));
                }
            }.start();

        } else {
            LOGGER.warn("Control producer not initialized, control flag not sent!");
        }
    }

    /**
     * Publishes events to Kafka raw topic.
     *
     * @param resourceGroupId Resource group
     * @param events Events to be published
     * @param jobId Job Id
     * @param jobStartTime Job start time
     * @param tenantName Tenant name
     * @param tenantId Tenant Id
     */
    public void publish(final long resourceGroupId, final List<String> events, final long jobId, final long jobStartTime, String tenantName, Long tenantId) {

        publish(resourceGroupId, events, jobId, jobStartTime, topic, false, false, "", tenantId, tenantName, "0", "", "", "", "", "", "GMT");
    }

    private final AtomicLong count = new AtomicLong(0);

    private List<String> encryptEvents(final List<String> events) throws Exception {

        final List<String> encryptedEvents = new ArrayList<>();
        for (String event : events) {
            encryptedEvents.add(EDUtil.encrypt(event));
        }

        return encryptedEvents;
    }

    /**
     * Publishes events to Kafka raw topic.
     *
     * @param resourceGroupId Resource group
     * @param events Events to be published
     * @param jobId Job Id
     * @param jobStartTime Job start time
     * @param topic Kafka raw topic to which the events would be published
     * @param encrypt Set if the messages are to be encrypted prior to
     * publishing
     * @param compressionEnabled Is compression enabled?
     * @param extraInfo Additional information
     * @param tenantId tenant identifier
     * @param ingestionNodeId ingestion Node identifier
     * @param tenantName Tenant name
     * @param collectionMethod Collection Method
     * @param customField1 Custom fields
     * @param mediaType media type
     * @param customField2 custom fields
     * @param customField3 custom fields
     * @param tenantTz Tenant time zone
     *
     * @return List of unpublished events
     */
    public boolean publish(final long resourceGroupId, List<String> events, final long jobId, final long jobStartTime,
            final String topic, final boolean encrypt, final boolean compressionEnabled, final String extraInfo,
            final long tenantId, final String tenantName, final String ingestionNodeId, final String collectionMethod, final String mediaType,
            final String customField1, final String customField2, final String customField3, final String tenantTz) {

        final boolean[] errorWrapper = new boolean[]{false}; // dirty hack

        LOGGER.trace("[ResGrpId:{}] P:{} Encrypt:{} Compress:{} Events # {}", resourceGroupId, producer != null, encrypt, compressionEnabled, events.size());
        if (producer != null) {

            if (encrypt) {
                LOGGER.debug("[ResGrpId:{}] Encrypting events ..", resourceGroupId);
                try {
                    events = encryptEvents(events);
                } catch (Exception ex) {
                    errorWrapper[0] = true;
                    LOGGER.error("[ResGrpId:{}] Error while encrypting the events", resourceGroupId, ex);
                }
            }

            if (!errorWrapper[0]) {

                byte[] bytes = null;
                if (compressionEnabled) {
                    try {
                        bytes = compress((ArrayList) events, compressionType);
                        LOGGER.info("[ResGrpId:{}] Compressed # {} events into # {} bytes!", resourceGroupId, events.size(), bytes.length);
                    } catch (Exception ex) {
                        errorWrapper[0] = true;
                        LOGGER.error("[ResGrpId:{}] Error during compression", resourceGroupId, ex);
                    }

                    if (bytes != null) {

                        LOGGER.trace("[ResGrpId:{}] Publishing events now ..", resourceGroupId);
                        final RawMessage message = new RawMessage(jobId, jobStartTime, resourceGroupId, "", bytes, encrypt, compressionEnabled,
                                extraInfo, tenantId, tenantName, ingestionNodeId, collectionMethod, mediaType, customField1, customField2, customField3, tenantTz);
                        message.setCompressionType(compressionType);
                        producer.send(new ProducerRecord(topic == null || topic.isEmpty() ? this.topic : topic,
                                Long.toString(count.getAndIncrement()), message), (RecordMetadata rm, Exception excptn) -> {
                            if (excptn != null) {
                                excptn.printStackTrace();
                                LOGGER.error("Error publishing the events", excptn);
                                errorWrapper[0] = true;
                            }
                        });
                    }
                } else {
                    ArrayList<String> failedEvents = new ArrayList();
                    for (String event : events) {

                        final RawMessage message = new RawMessage(jobId, jobStartTime, resourceGroupId, event, new byte[0], encrypt, compressionEnabled,
                                extraInfo, tenantId, tenantName, ingestionNodeId, collectionMethod, mediaType, customField1, customField2, customField3, tenantTz);
                        message.setCompressionType(compressionType);
                        producer.send(new ProducerRecord(topic == null || topic.isEmpty() ? this.topic : topic,
                                Long.toString(count.getAndIncrement()), message), (RecordMetadata rm, Exception excptn) -> {
                            if (excptn != null) {
                                LOGGER.error("Error publishing the events", excptn);
                                errorWrapper[0] = true;
                                failedEvents.add(event);
                            }
                        });
                    }

                    if (errorWrapper[0]) {
                        events.clear();
                        events.addAll(failedEvents);
                    }
                }

                LOGGER.trace("[ResGrpId:{}] Events: -Count # {} -Bytes # {} PUBLISHED? {}", resourceGroupId, events.size(),
                        bytes == null ? -1 : bytes.length, !errorWrapper[0]);

                if (errorWrapper[0]) { // IF ERROR
                    writeKafkaSendFailedEventsToFile(events, resourceGroupId, jobId, jobStartTime, topic == null || topic.isEmpty() ? this.topic : topic, encrypt, compressionEnabled, extraInfo,
                            tenantId, tenantName, ingestionNodeId, collectionMethod, mediaType, customField1,
                            customField2, customField3, tenantTz, DSType.ACTIVITY);
                } else {
                    // update counts
                    synchronized (EVENT_COUNTS) {
                        final String rgStr = resourceGroupId + "";
                        final Map<String, Counter> countMap = EVENT_COUNTS.get(COUNT_KEYS.EVENTS_PUBLISHED.name());
                        if (countMap.containsKey(rgStr)) {
                            countMap.get(rgStr).incrementCount(events.size());
                        } else {
                            countMap.put(rgStr, new Counter(new HashMap<String, String>() {
                                {
                                    put(JOB_ID.name(), jobId + "");
                                    put(TENANT_ID.name(), tenantId + "");
                                    put(RESOURCE_GROUP_ID.name(), rgStr);

                                }
                            }, events.size()));
                        }

                        if (!checkZookeeper) {
                            final String date = LocalDate.now().format(EPD_FORMATTER);
                            Long eventPerDay = EVENTS_PUBLISHED_PER_DAY.get(date);
                            if (eventPerDay == null) {
                                eventPerDay = 0L;
                            }
                            EVENTS_PUBLISHED_PER_DAY.put(date, eventPerDay + events.size());
                            LOGGER.trace("EPPD:{}", EVENTS_PUBLISHED_PER_DAY);
                        }
                    }

                }
            }
        } else {
            //write failed events to file
            errorWrapper[0] = true;
            writeKafkaSendFailedEventsToFile(events, resourceGroupId, jobId, jobStartTime, topic == null || topic.isEmpty() ? this.topic : topic, encrypt, compressionEnabled, extraInfo,
                    tenantId, tenantName, ingestionNodeId, collectionMethod, mediaType, customField1,
                    customField2, customField3, tenantTz, DSType.ACTIVITY);
        }

        return !errorWrapper[0];
    }

    public boolean publishUsers(List<String> users, final long jobId, final long jobStartTime,
            final String topic, final boolean encrypt, final boolean compressionEnabled, final String extraInfo,
            final long tenantId, final String tenantName, final String ingestionNodeId, final String collectionMethod, final String mediaType,
            final String customField1, final String customField2, final String customField3, final String tenantTz, final String datasourceId) {

        final boolean[] errorWrapper = new boolean[]{false}; // dirty hack
        final String datasource = customField1;

        LOGGER.trace("P:{} Encrypt:{} Compress:{} Events # {}", producer != null, encrypt, compressionEnabled, users.size());
        if (producer != null) {

            if (encrypt) {
                LOGGER.debug("Encrypting users ..");
                try {
                    users = encryptEvents(users);
                } catch (Exception ex) {
                    errorWrapper[0] = true;
                    LOGGER.error("Error while encrypting users ..", ex);
                }
            }

            if (!errorWrapper[0]) {

                byte[] bytes = null;
                if (compressionEnabled) {
                    try {
                        bytes = compress((ArrayList) users, compressionType);
                        LOGGER.trace("Compressed # {} users into # {} bytes!", users.size(), bytes.length);
                    } catch (Exception ex) {
                        errorWrapper[0] = true;
                        LOGGER.error("Error during compression", ex);
                    }

                    if (bytes != null) {

                        LOGGER.trace("Publishing users now ..");
                        final RawMessage message = new RawMessage(jobId, jobStartTime, -1L, "", bytes, encrypt, compressionEnabled,
                                extraInfo, tenantId, tenantName, ingestionNodeId, collectionMethod, mediaType, customField1, customField2, customField3, tenantTz);
                        message.setCompressionType(compressionType);
                        producer.send(new ProducerRecord(topic == null || topic.isEmpty() ? this.topic : topic,
                                Long.toString(count.getAndIncrement()), message), (RecordMetadata rm, Exception excptn) -> {
                            if (excptn != null) {
                                LOGGER.error("Error publishing users!", excptn);
                                errorWrapper[0] = true;
                            }
                        });
                    }
                } else {
                    ArrayList<String> failedEvents = new ArrayList();
                    for (String event : users) {

                        final RawMessage message = new RawMessage(jobId, jobStartTime, -1L, event, new byte[0], encrypt, compressionEnabled,
                                extraInfo, tenantId, tenantName, ingestionNodeId, collectionMethod, mediaType, customField1, customField2, customField3, tenantTz);
                        message.setCompressionType(compressionType);
                        producer.send(new ProducerRecord(topic == null || topic.isEmpty() ? this.topic : topic,
                                Long.toString(count.getAndIncrement()), message), (RecordMetadata rm, Exception excptn) -> {
                            if (excptn != null) {
                                LOGGER.error("Error publishing users!", excptn);
                                errorWrapper[0] = true;
                                failedEvents.add(event);
                            }
                        });
                    }

                    if (errorWrapper[0]) {
                        users.clear();
                        users.addAll(failedEvents);
                    }
                }

                LOGGER.trace("Users: -Count # {} -Bytes # {} PUBLISHED? {}", users.size(),
                        bytes == null ? -1 : bytes.length, !errorWrapper[0]);

                if (errorWrapper[0]) { // IF ERROR
                    writeKafkaSendFailedEventsToFile(users, Long.parseLong(datasourceId), jobId, jobStartTime, topic == null || topic.isEmpty() ? this.topic : topic, encrypt, compressionEnabled, extraInfo,
                            tenantId, tenantName, ingestionNodeId, collectionMethod, mediaType, customField1,
                            customField2, customField3, tenantTz, DSType.USERS);
                } else {
                    // update counts
                    synchronized (EVENT_COUNTS) {

                        final Map<String, Counter> countMap = EVENT_COUNTS.get(COUNT_KEYS.USERS_PUBLISHED.name());
                        if (countMap.containsKey(datasourceId)) {
                            countMap.get(datasourceId).incrementCount(users.size());
                        } else {
                            countMap.put(datasourceId, new Counter(new HashMap<String, String>() {
                                {
                                    put(DATASOURCE.name(), datasource);
                                    put(JOB_ID.name(), jobId + "");
                                    put(TENANT_ID.name(), tenantId + "");
                                }
                            }, users.size()));
                        }
                    }
                }
            }
        } else {
            errorWrapper[0] = true;
            writeKafkaSendFailedEventsToFile(users, Long.parseLong(datasourceId), jobId, jobStartTime, topic == null || topic.isEmpty() ? this.topic : topic, encrypt, compressionEnabled, extraInfo,
                    tenantId, tenantName, ingestionNodeId, collectionMethod, mediaType, customField1,
                    customField2, customField3, tenantTz, DSType.USERS);
        }

        return !errorWrapper[0];
    }

    public boolean publishAccessData(List<String> data, final long jobId, final long jobStartTime,
            final String topic, final boolean encrypt, final boolean compressionEnabled, final String extraInfo,
            final long tenantId, final String tenantName, final String ingestionNodeId, final String collectionMethod, final String mediaType,
            final String customField1, final String customField2, final String customField3, final String tenantTz, final String datasourceId, 
            final long resourceGroupId) {

        final boolean[] errorWrapper = new boolean[]{false}; // dirty hack
        final String datasource = customField1;

        LOGGER.trace("P:{} Encrypt:{} Compress:{} Data # {}", producer != null, encrypt, compressionEnabled, data.size());
        if (producer != null) {

            if (encrypt) {
                LOGGER.debug("Encrypting data ..");
                try {
                    data = encryptEvents(data);
                } catch (Exception ex) {
                    errorWrapper[0] = true;
                    LOGGER.error("Error while encrypting access data ..", ex);
                }
            }

            if (!errorWrapper[0]) {

                byte[] bytes = null;
                if (compressionEnabled) {
                    try {
                        bytes = compress((ArrayList) data, compressionType);
                        LOGGER.trace("Compressed # {} data into # {} bytes!", data.size(), bytes.length);
                    } catch (Exception ex) {
                        errorWrapper[0] = true;
                        LOGGER.error("Error during compression", ex);
                    }

                    if (bytes != null) {

                        LOGGER.trace("Publishing data now ..");
                        final RawMessage message = new RawMessage(jobId, jobStartTime, resourceGroupId, "", bytes, encrypt, compressionEnabled,
                                extraInfo, tenantId, tenantName, ingestionNodeId, collectionMethod, mediaType, customField1, customField2, customField3, tenantTz);
                        message.setCompressionType(compressionType);
                        producer.send(new ProducerRecord(topic == null || topic.isEmpty() ? this.topic : topic,
                                Long.toString(count.getAndIncrement()), message), (RecordMetadata rm, Exception excptn) -> {
                            if (excptn != null) {
                                LOGGER.error("Error publishing users!", excptn);
                                errorWrapper[0] = true;
                            }
                        });
                    }
                } else {
                    ArrayList<String> failedEvents = new ArrayList();
                    for (String event : data) {

                        final RawMessage message = new RawMessage(jobId, jobStartTime, resourceGroupId, event, new byte[0], encrypt, compressionEnabled,
                                extraInfo, tenantId, tenantName, ingestionNodeId, collectionMethod, mediaType, customField1, customField2, customField3, tenantTz);
                        message.setCompressionType(compressionType);
                        producer.send(new ProducerRecord(topic == null || topic.isEmpty() ? this.topic : topic,
                                Long.toString(count.getAndIncrement()), message), (RecordMetadata rm, Exception excptn) -> {
                            if (excptn != null) {
                                LOGGER.error("Error publishing access data!", excptn);
                                errorWrapper[0] = true;
                                failedEvents.add(event);
                            }
                        });
                    }

                    if (errorWrapper[0]) {
                        data.clear();
                        data.addAll(failedEvents);
                    }
                }

                LOGGER.trace("Access data: -Count # {} -Bytes # {} PUBLISHED? {}", data.size(),
                        bytes == null ? -1 : bytes.length, !errorWrapper[0]);

                if (errorWrapper[0]) { // IF ERROR
                    writeKafkaSendFailedEventsToFile(data, Long.parseLong(datasourceId), jobId, jobStartTime, topic == null || topic.isEmpty() ? this.topic : topic, encrypt, compressionEnabled, extraInfo,
                            tenantId, tenantName, ingestionNodeId, collectionMethod, mediaType, customField1,
                            customField2, customField3, tenantTz, DSType.ACCESS);
                } else {
                    // update counts
                    synchronized (EVENT_COUNTS) {

                        final Map<String, Counter> countMap = EVENT_COUNTS.get(COUNT_KEYS.ACCESS_DATA_PUBLISHED.name());
                        if (countMap.containsKey(datasourceId)) {
                            countMap.get(datasourceId).incrementCount(data.size());
                        } else {
                            countMap.put(datasourceId, new Counter(new HashMap<String, String>() {
                                {
                                    put(DATASOURCE.name(), datasource);
                                    put(JOB_ID.name(), jobId + "");
                                    put(TENANT_ID.name(), tenantId + "");
                                }
                            }, data.size()));
                        }
                    }
                }
            }
        } else {
            errorWrapper[0] = true;
            writeKafkaSendFailedEventsToFile(data, Long.parseLong(datasourceId), jobId, jobStartTime, topic == null || topic.isEmpty() ? this.topic : topic, encrypt, compressionEnabled, extraInfo,
                    tenantId, tenantName, ingestionNodeId, collectionMethod, mediaType, customField1,
                    customField2, customField3, tenantTz, DSType.USERS);
        }

        return !errorWrapper[0];
    }

   /**
     * Publishes single event to Kafka raw topic.
     *
     * @param resourceGroupId Resource group
     * @param event Event to be published
     * @param jobId Job Id
     * @param jobStartTime Job start time
     * @param topic Topic Name to publish to
     * @param tenantId Tenant Id
     * @deprecated 
     */
    public boolean publish(final long resourceGroupId, final String event, final long jobId, final long jobStartTime, final String topic, final long tenantId) {
        return publish(resourceGroupId, event, jobId, jobStartTime, topic, tenantId, null, null, null, null, null);
    }

    /**
     * Publishes event to the Kafka topic. The event is posted to a configured
     * topic. Also, the event is prefixed with unique event Id randomly
     * generated.
     *
     * @param resourceGroupId Resource group Id for the event
     * @param event The raw event in string format
     * @param jobId Job Id
     * @param jobStartTime Job start time
     * @param topic Kafka raw topic to which the events would be published
     * @param tenantId Tenant Id
     * @param extraInfo Additional information
     * @param tenantId tenant identifier
     * @param customField1 Custom fields
     * @param customField2 custom fields
     * @param customField3 custom fields
     * @param node Node Name
     * @return True if the event is published successfully
     */
    public boolean publish(final long resourceGroupId, final String event, final long jobId, final long jobStartTime, final String topic, final long tenantId,
            final String extraInfo, final String customField1, final String customField2, final String customField3, final String node) {

        if (producer != null) {

            final RawMessage message = new RawMessage(jobId, jobStartTime, resourceGroupId, event);
            message.setTenantId(tenantId);
            message.setCompressionType("none");

            if (extraInfo != null) {
                message.setExtraInfo(extraInfo);
            }
            if (customField1 != null) {
                message.setCustomField1(customField1);
            }
            if (customField2 != null) {
                message.setCustomField2(customField2);
            }
            if (customField3 != null) {
                message.setCustomField3(customField3);
            }
            if (node != null) {
                message.setIngestionNodeId(node);
            }

            producer.send(new ProducerRecord(topic == null || topic.isEmpty() ? this.topic : topic, (String) null, message), new Callback() {
                @Override
                public void onCompletion(RecordMetadata metadata, Exception e) {
                    if (e != null) {
                        LOGGER.error("Exception caught during publishing events ", e);
                        kafkaPublishSucceed = false;
                    }
                }
            });

            if (!kafkaPublishSucceed) {
                return false;
            }

//            final String rgStr = resourceGroupId + "";
//            final String jobIdStr = jobId + "";
//            if (isControlFlag(event)) {
//                return true;
//            }
//            if (EVENT_COUNTS.containsKey(COUNT_KEYS.EVENTS_PUBLISHED.name())) {
//
//                final Map<String, Counter> countMap = EVENT_COUNTS.get(COUNT_KEYS.EVENTS_PUBLISHED.name());
//
//                if (countMap.containsKey(rgStr)) {
//                    final Counter cnt = countMap.get(rgStr);
//                    cnt.incrementCount();
//                    countMap.put(rgStr, cnt);
//                } else {
//                    final Counter cnt = new Counter();
//                    final Map<String, String> ids = new HashMap<>();
//                    ids.put(JOB_ID.name(), jobIdStr);
//                    ids.put(RESOURCE_GROUP_ID.name(), rgStr);
//                    cnt.setIds(ids);
//                    cnt.setCount(1L);
//                    cnt.setStTime(System.currentTimeMillis());
//                    countMap.put(rgStr, cnt);
//                }
//
//            } else {
//
//                final Counter cnt = new Counter();
//                final Map<String, String> ids = new HashMap<>();
//                ids.put(JOB_ID.name(), jobIdStr);
//                ids.put(RESOURCE_GROUP_ID.name(), rgStr);
//                cnt.setIds(ids);
//                cnt.setCount(1L);
//                cnt.setStTime(System.currentTimeMillis());
//                final Map<String, Counter> countMap = new HashMap<>();
//                countMap.put(rgStr, cnt);
//
//                EVENT_COUNTS.put(COUNT_KEYS.EVENTS_PUBLISHED.name(), countMap);
//            }
        }

        return true;
    }

    /**
     * Returns true if Kafka producer is initialized successfully
     *
     * @return true of Kafka producer is initialized successfully
     */
    public boolean isInitialized() {
        return initialized;
    }

    /**
     * Returns error message
     *
     * @return Error message
     */
    public String getError() {
        return error;
    }

    /**
     * Returns exception
     *
     * @return Exception
     */
    public Exception getException() {
        return exception;
    }

    private boolean isControlFlag(String event) {

        return event.endsWith(BOF) || event.endsWith(EOF) || event.endsWith(ERROR) || event.endsWith(CONTROL);
    }
   /**
     * Saves Events that failed to publish to a file in HDFS 
     *
     * @param kafkaSendFailedEvents Resource group
     * @param resourceGroupId Events to be published
     * @param jobId Job Id
     * @param jobStartTime Job start time
     * @param topic Topic name
     * @param encrypt Encrypt when storing
     * @param compress Compress when storing
     * @param extraInfo Additional information
     * @param tenantId Tenant ID
     * @param  tenantName Tenant Name
     * @param ingestionNodeId Ingestion Node Id
     * @param collectionMethod Collection Method
     * @param  mediaType MediaTYpe
     * @param customField1 Custom Field
     * @param customField2 Custom Field
     * @param customField3 Custom Field
     * @param tenantTz Tenant Timezone
     * @param dsType Datasoruce type
     */
    private void writeKafkaSendFailedEventsToFile(List<String> kafkaSendFailedEvents, final long resourceGroupId, final long jobId,
            final long jobStartTime, final String topic, final boolean encrypt, final boolean compress, String extraInfo, final long tenantId, final String tenantName, final String ingestionNodeId, final String collectionMethod, final String mediaType, final String customField1,
            final String customField2, final String customField3, final String tenantTz, DSType dsType) {

        String filename = dsType.toString() + "_" + resourceGroupId + "_" + jobId + "_" + jobStartTime + "_" + topic + "_" + encrypt + "_" + compress + "_" + extraInfo + "_"
                + tenantId + "_" + tenantName + "_" + ingestionNodeId + "_" + collectionMethod + "_" + mediaType + "_" + customField1 + "_" + customField2 + "_" + customField3 + "_" + tenantTz + ".txt";

        String failedEventsFile = failedEventsFolder + "/" + filename;
        LOGGER.debug("Writing events in FailedFolder {} and in file - {}", failedEventsFolder, failedEventsFile);
        BufferedWriter writer = null;
        FileWriter fw = null;

        try {
            fw = new FileWriter(failedEventsFile);
            writer = new BufferedWriter(fw);
            for (String evnt : kafkaSendFailedEvents) {
                writer.write(evnt);
                writer.newLine();
            }
        } catch (FileNotFoundException ex) {
            LOGGER.error(ex);
        } catch (IOException ex) {
            LOGGER.error(ex);
        } finally {
            try {
                if (writer != null) {
                    writer.close();
                }
                if (fw != null) {
                    fw.close();
                }
            } catch (IOException ex) {
                LOGGER.error(ex);
            }

        }
        if (failedEventsSizeInBytesLimit != -1) {
            try {
                Path folder = Paths.get(failedEventsFolder);
                long size = Files.walk(folder)
                        .filter(p -> p.toFile().isFile())
                        .mapToLong(p -> p.toFile().length())
                        .sum();

                LOGGER.trace("failedEventsSizeInBytes: {}", failedEventsSizeInBytes);
                failedEventsSizeInBytes.set(size);
            } catch (IOException ioe) {
                LOGGER.error(ioe);
            }
        }
    }

    public static long getFailedEventsSizeInBytes() {
        return failedEventsSizeInBytes.get();
    }

    public void runFailedEventsThread(KafkaConfigBean kcb, KAFKA_SOURCE source) {
        try {
            if (kcb.getFailedEventsFolder() == null || kcb.getFailedEventsFolder().isEmpty()) {
                return;
            }

            final Thread t = new Thread(new PublishFailedEventsTask(kcb));
            t.start();
        } catch (Exception ex) {
            LOGGER.error("Error initializing Kafka client", ex);
        }
        LOGGER.info("PublishFailedEventsTask task started ");
    }

    public String getCompressionType() {
        return compressionType;
    }

    public KafkaConfigBean getKcb() {
        return kcb;
    }

}
```