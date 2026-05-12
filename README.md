# Real-Time Stock Market Pipeline with Kafka, Spark & AWS

Real-time data engineering project inspired by the excellent tutorial from Darshil Parmar:  
https://www.youtube.com/watch?v=KerNf0NANMo

This version was modernized and adapted with:
- Kafka KRaft mode (without ZooKeeper)
- Spark Structured Streaming

---

# Architecture

Python Producer → Apache Kafka (EC2) → Spark Structured Streaming → Amazon S3

The producer sends stock market data in real time to Kafka.  
Spark consumes the Kafka stream and continuously writes processed data into Amazon S3.

---

# Technologies Used

- Python
- Apache Kafka
- Spark Structured Streaming
- AWS EC2
- Amazon S3
- Hadoop AWS Connector
- Kafka Python
- PySpark

---

# Main Challenges Encountered

This project involved many real-world debugging situations:

- Security Group configuration on AWS
- EC2 public connectivity issues
- Kafka listener and advertised.listeners configuration
- Spark Structured Streaming Kafka integration
- Topic creation and partition errors
- Producer connection problems
- Kafka Python compatibility issues
- Windows + Spark + Kafka networking issues

Several hours were spent debugging networking and Kafka configuration before the pipeline successfully worked end-to-end