package spark.streaming;

import org.apache.spark.SparkConf;
import org.apache.spark.streaming.Durations;
import org.apache.spark.streaming.api.java.*;
import scala.Tuple2;
import java.util.Arrays;

public class Stream {

    public static void main(String[] args) throws Exception {

        SparkConf conf = new SparkConf()
                .setAppName("NetworkWordCount")
                .setMaster("local[*]");

        JavaStreamingContext jssc = new JavaStreamingContext(conf, Durations.seconds(1));
        jssc.sparkContext().setLogLevel("ERROR"); // ← أضف هذا السطر

        // الاتصال بـ localhost:9999 لاستقبال البيانات
        JavaReceiverInputDStream<String> lines = jssc.socketTextStream("127.0.0.1", 9999);

        // تقسيم الأسطر إلى كلمات
        JavaDStream<String> words = lines.flatMap(
                x -> Arrays.asList(x.split(" ")).iterator()
        );

        // عدّ الكلمات
        JavaPairDStream<String, Integer> wordCounts = words
                .mapToPair(s -> new Tuple2<>(s, 1))
                .reduceByKey((i1, i2) -> i1 + i2);

        // طباعة النتائج
        wordCounts.print();

        jssc.start();
        jssc.awaitTermination();
    }
}