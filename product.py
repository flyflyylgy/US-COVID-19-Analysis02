

from kafka import KafkaProducer
import json
import time
from datetime import datetime
import logging
from kafka.admin import KafkaAdminClient, NewTopic

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger('covid-producer')


def setup_kafka():
    """设置Kafka主题，确保每次运行都从干净状态开始"""
    try:
        admin_client = KafkaAdminClient(
            bootstrap_servers='192.168.88.130:9092',
            client_id='covid-producer-setup'
        )

        existing_topics = admin_client.list_topics()
        if 'covid_data' in existing_topics:
            admin_client.delete_topics(['covid_data'])
            logger.info("已删除现有主题，等待清理...")
            time.sleep(2)

        topic_list = [NewTopic(
            name="covid_data",
            num_partitions=1,
            replication_factor=1,
            topic_configs={
                'retention.ms': '86400000',
                'cleanup.policy': 'delete'
            }
        )]
        admin_client.create_topics(new_topics=topic_list, validate_only=False)
        logger.info("成功创建Kafka主题")

    except Exception as e:
        logger.error(f"Kafka设置失败: {str(e)}")
        raise


def create_producer():
    """创建高可靠的Kafka生产者"""
    return KafkaProducer(
        bootstrap_servers=['192.168.88.130:9092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        acks='all',
        retries=5,
        max_in_flight_requests_per_connection=1,
        compression_type='snappy',
        linger_ms=50,
        batch_size=32768,
        request_timeout_ms=30000
    )


def send_data():
    """从文件读取数据并发送到Kafka"""
    setup_kafka()
    producer = create_producer()
    sent_count = 0
    start_time = time.time()

    # 州级数据缓存
    state_cache = {}

    try:
        with open('filtered_us-counties_2020-01-21_to_2020-04-15.txt', 'r') as f:
            for line_num, line in enumerate(f, 1):
                try:
                    parts = line.strip().split('\t')
                    if len(parts) != 5:
                        logger.warning(f"行 {line_num} 格式不正确，跳过")
                        continue

                    date, county, state, cases, deaths = parts

                    # 数据验证
                    cases = max(0, int(cases))
                    deaths = max(0, int(deaths))

                    message = {
                        "date": date,
                        "county": county,
                        "state": state,
                        "cases": cases,
                        "deaths": deaths,
                        "timestamp": datetime.utcnow().isoformat() + 'Z',
                        "line_id": line_num
                    }

                    future = producer.send('covid_data', value=message)
                    future.add_callback(
                        lambda _, msg=message: logger.debug(f"成功发送: {msg['state']}-{msg['county']}")
                    )
                    future.add_errback(
                        lambda e, msg=message: logger.error(f"发送失败: {msg['state']}-{msg['county']}, 错误: {str(e)}")
                    )

                    sent_count += 1

                    if line_num % 100 == 0:
                        producer.flush()
                        elapsed = time.time() - start_time
                        logger.info(f"已处理 {line_num} 行，发送 {sent_count} 条，速率: {sent_count / elapsed:.2f} 条/秒")

                    time.sleep(0.001)

                except ValueError as e:
                    logger.error(f"行 {line_num} 数据转换错误: {str(e)}")
                except Exception as e:
                    logger.error(f"处理行 {line_num} 时出错: {str(e)}")

    except KeyboardInterrupt:
        logger.info("\n用户中断操作")
    except Exception as e:
        logger.error(f"发送过程中出错: {str(e)}")
    finally:
        producer.flush()
        producer.close()
        elapsed = time.time() - start_time
        logger.info(f"发送完成。总计发送: {sent_count} 条，平均速率: {sent_count / elapsed:.2f} 条/秒")


if __name__ == "__main__":
    logger.info("启动疫情数据生产者...")
    send_data()