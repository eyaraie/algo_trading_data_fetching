from pyflink.datastream import StreamExecutionEnvironment, TimeCharacteristic
from pyflink.common import Types, Time
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaSink, KafkaRecordSerializationSchema
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream.functions import ProcessWindowFunction
from pyflink.datastream.window import TumblingProcessingTimeWindows
import json

env = StreamExecutionEnvironment.get_execution_environment()
env.set_parallelism(1)
env.set_stream_time_characteristic(TimeCharacteristic.ProcessingTime)

source = KafkaSource.builder() \
    .set_bootstrap_servers("redpanda:9092") \
    .set_topics("klines-1m") \
    .set_group_id("flink-1m") \
    .set_value_only_deserializer(SimpleStringSchema()) \
    .build()

sink = KafkaSink.builder() \
    .set_bootstrap_servers("redpanda:9092") \
    .set_record_serializer(
        KafkaRecordSerializationSchema.builder() \
        .set_topic("klines-5m-closed") \
        .set_value_serialization_schema(SimpleStringSchema()) \
        .build()
    ).build()

ds = env.from_source(source, watermark_strategy=None, source_name="kafka-1m")
mapped = ds.map(lambda s: json.loads(s), output_type=Types.MAP(Types.STRING, Types.STRING))

class OHLCV5m(ProcessWindowFunction):
    def process(self, key, context, elements, out):
        el = list(elements)
        if not el:
            return
        el = sorted(el, key=lambda x: int(x["ts"]))
        o = float(el[0]["open"]); c = float(el[-1]["close"])
        h = max(float(x["high"]) for x in el)
        l = min(float(x["low"]) for x in el)
        v = sum(float(x["volume"]) for x in el)
        out.collect(json.dumps({
            "pair": key,
            "ts_close": int(el[-1]["ts"]),
            "open": o, "high": h, "low": l, "close": c, "volume": v
        }))

windowed = mapped \
    .key_by(lambda x: x["pair"]) \
    .window(TumblingProcessingTimeWindows.of(Time.minutes(5))) \
    .process(OHLCV5m(), output_type=Types.STRING())

windowed.sink_to(sink)
env.execute("mvp-1m-to-5m-closed")
