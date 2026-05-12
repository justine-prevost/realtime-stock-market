https://kafka.apache.org/quickstart/

# This scenario is for learning
# In reality we would need for ex 3 different EC2 instance for 3 brokers
# Another way is to simulate this by copy-pasting the config/service-properties files
# Inside each files we would change -> change step 4 : (node.i=2, 9093 and 19093, server2 etc...)
        # - node.id=1
        # - listeners=PLAINTEXT://:9092,CONTROLLER://:19092
        # - log.dirs=/tmp/server1/kraft-combined-logs
        # Plus add this line in each file : controller.quorum.voters=1@localhost:19092,2@localhost:19093,3@localhost:19094


## So first we need to be connected to the EC2 instance from our local machine
## Step 1 : download the compressed version of Apache Kafka + uncompressed it and go inside
wget https://dlcdn.apache.org/kafka/4.2.0/kafka_2.13-4.2.0.tgz
tar -xzf kafka_2.13-4.2.0.tgz

# Apache Kafka runs on top of JVM (Java Virtual Machine) 
# So we need java on our machine (java -version)

## Step 2 : install Java in the EC2 instance + check (must have Java 17+ install)
sudo yum install java-17-amazon-corretto -y # It's the official Java version for AWS
java -version

## Step 3 : go inside the folder + generate a cluster ID, needed for KRaft mode
cd kafka_2.13-4.2.0/

KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"

## Step 4 : inside config/server.properties, change in advertised.listeners localhost to the EC2 instance public IP
sudo nano config/server.properties
--> advertised.listeners=PLAINTEXT://{EC2_PUBLIC_IP}:9092
--> CTRL + O + enter # to save 
--> CTRL + X # To quit the file
# See the beginning for the simulated version, still need to do the sudo nano ... though

## Step 5 : format log directories + start Kafka (will start the Broker)
bin/kafka-storage.sh format --standalone -t $KAFKA_CLUSTER_ID -c config/server.properties
bin/kafka-server-start.sh config/server.properties
# If it doesn't work, it's because we took t2.micro and we don't have enough space, so : 
export KAFKA_HEAP_OPTS="-Xmx256M -Xms128M"
bin/kafka-server-start.sh config/server.properties

# Don't use standalone if 3 brokers are simulated, instead use (same ID, different serverX) : 
# bin/kafka-storage.sh format -t $KAFKA_CLUSTER_ID -c config/server1.properties

## Step 6 : create a topic (--topic + topic-name)
# First open a new tab
cd kafka_2.13-4.2.0

bin/kafka-topics.sh --create \
    --topic quickstart-events \
    --bootstrap-server {Put Public IP EC2}:9092 \
    --replication-factor 1 \
    --partitions 1

# {Put Public IP EC2} only if producer is outside EC2
# With partitions we have scability and parallele processing
# replication-factor = copied data in the different broker
# Here we only have 1 broker, but with 3 simulated brokers for exemples we can increase the numbers

## Step 7 : Producer
bin/kafka-console-producer.sh \
    --topic quickstart-events \
    --bootstrap-server {Put Public IP EC2}:9092

# {Put Public IP EC2} only if producer is outside EC2

## Step 8 : Consumer 
# In a new tab
cd kafka_2.13-4.2.0

bin/kafka-console-consumer.sh \
    --topic quickstart-events \
    --from-beginning \
    --bootstrap-server {Put Public IP EC2}:9092

# {Put Public IP EC2} only if producer is outside EC2


            ## What would happen in real life with 3 EC2 ?
# Step 1, 2, 3 are the same, for *each* EC2
# Step 4 : 
    # - EC2-1 -> node.id=1 etc...
    # - We add in each : controller.quorum.voters=1@IP_EC2_1:19092,2@IP_EC2_2:19092,3@IP_EC2_3:19092
    # - We add in each : advertised.listeners=PLAINTEXT://IP_EC2_X:9092
# Step 5 : # bin/kafka-storage.sh format -t $KAFKA_CLUSTER_ID -c config/server1.properties + Normal start
# Step 6 : we can --replication-factor 3 --partitions 3 (partitions can have inferior or superiror number)
# Step 7 and 8 are the same


            ## listeners vs advertised.listeners
# listeners = where Kafka listens (server side)
# advertised.listeners = what Kafka tells clients to use (client side)

    # Example:
# listeners=PLAINTEXT://0.0.0.0:9092
    # → Kafka listens on all network interfaces

# advertised.listeners=PLAINTEXT://localhost:9092
    # → works only if producer/consumer are on the same machine

# advertised.listeners=PLAINTEXT://PUBLIC_IP_EC2:9092
    # → required if producer/consumer are outside EC2