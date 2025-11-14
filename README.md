# YouTube Streaming Data Pipeline

> A real-time data engineering pipeline for YouTube video metrics analysis using Kafka, KSQL, and Python

## 🎯 Project Overview

Event-driven data pipeline that ingests YouTube API data, processes metrics in real-time, and tracks video performance changes using stream processing.

## 🏗️ Architecture
```
YouTube API → Python Producer → Kafka → KSQL → Analytics Tables
                     ↓
              Schema Registry (Avro)
```

## 💡 Key Features

- **Change Detection**: Track video metrics evolution (views, likes, comments)
- **Real-time Processing**: Sub-second latency from API to analytics
- **Historical Comparison**: Previous vs current state tracking
- **Scalable Design**: Event-driven architecture for horizontal scaling

## 🛠️ Tech Stack

- **Stream Processing**: Apache Kafka, KSQL
- **Data Serialization**: Avro with Schema Registry
- **Data Ingestion**: Python (confluent-kafka)
- **Data Source**: YouTube Data API v3

## 📦 Installation

### Prerequisites

- Python 3.8+
- Apache Kafka + KSQL
- Confluent Schema Registry
- YouTube Data API v3 key

### Setup

1. Clone the repository:
```bash
git clone https://github.com/bastianns/youtube-streaming-data-pipeline.git
cd youtube-streaming-data-pipeline
```

2. Create virtual environment:
```bash
python3 -m venv env
source env/bin/activate
```

3. Install dependencies:
```bash
pip install -r requirements.txt
```

4. Configure API credentials:
```bash
cp config.example.py config.py
# Edit config.py with your API keys
```

## 🚀 Usage

### 1. Start Kafka & KSQL

Ensure Kafka, Zookeeper, Schema Registry, and KSQL are running.

### 2. Create KSQL Stream
```sql
CREATE STREAM youtube_videos 
WITH (
  KAFKA_TOPIC='youtube_videos',
  VALUE_FORMAT='AVRO'
);
```

### 3. Create Change Tracking Table
```sql
CREATE TABLE youtube_changes WITH (
  KAFKA_TOPIC = 'youtube_changes'
) AS
SELECT
  VIDEOID,
  LATEST_BY_OFFSET(TITLE) AS TITLE,
  LATEST_BY_OFFSET(COMMENTS, 2)[1] AS COMMENTS_PREVIOUS,
  LATEST_BY_OFFSET(COMMENTS, 2)[2] AS COMMENTS_CURRENT,
  LATEST_BY_OFFSET(VIEWS, 2)[1] AS VIEWS_PREVIOUS,
  LATEST_BY_OFFSET(VIEWS, 2)[2] AS VIEWS_CURRENT,
  LATEST_BY_OFFSET(LIKES, 2)[1] AS LIKES_PREVIOUS,
  LATEST_BY_OFFSET(LIKES, 2)[2] AS LIKES_CURRENT
FROM YOUTUBE_VIDEOS
GROUP BY VIDEOID
EMIT CHANGES;
```

### 4. Run Producer
```bash
python3 youtube_watcher.py
```

### 5. Query Data
```sql
-- View real-time data
SELECT * FROM youtube_videos EMIT CHANGES;

-- View change tracking
SELECT * FROM youtube_changes EMIT CHANGES;

-- Find videos with growth
SELECT 
  VIDEOID,
  TITLE,
  (VIEWS_CURRENT - VIEWS_PREVIOUS) AS VIEWS_GROWTH
FROM YOUTUBE_CHANGES
WHERE (VIEWS_CURRENT - VIEWS_PREVIOUS) > 0;
```

## 📊 Data Schema

### YouTube Videos Stream
```json
{
  "VIDEOID": "string",
  "TITLE": "string",
  "VIEWS": "int",
  "COMMENTS": "int",
  "LIKES": "int"
}
```

## 🔄 Data Flow

1. **Ingestion**: Python script fetches YouTube API data
2. **Serialization**: Data serialized to Avro format
3. **Streaming**: Published to Kafka topic
4. **Processing**: KSQL processes and transforms data
5. **Analytics**: Change tracking table maintains historical comparison

## 📈 Business Value

This pipeline enables:
- Real-time content performance monitoring
- Automated metric tracking
- Trend detection for video engagement
- Data-driven content strategy insights

## 🤝 Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

## 📝 License

This project is open source and available under the MIT License.

## 👤 Author

**Bastian Natanael Sibarani**
- GitHub: [@bastianns](https://github.com/bastianns)

## 🙏 Acknowledgments

- Confluent Platform for Kafka ecosystem
- YouTube Data API v3
