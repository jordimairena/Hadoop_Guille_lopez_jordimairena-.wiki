# WordCount y WordCount2

## Hadoop
### What is Hadoop?
The Apache Hadoop software library is a framework that allows for the distributed processing of large data sets across clusters of computers using simple programming models. It is designed to scale up from single servers to thousands of machines, each offering local computation and storage. Rather than rely on hardware to deliver high-availability, the library itself is designed to detect and handle failures at the application layer, so delivering a highly-available service on top of a cluster of computers, each of which may be prone to failures.

## Hadoop Map Reduce
### What is Hadoop Map Reduce?
Hadoop MapReduce is a software framework for easily writing applications which process vast amounts of data in-parallel on large clusters (thousands of nodes) of commodity hardware in a reliable, fault-tolerant manner.

## WordCount1
### Code:
````
import java.io.IOException;
import java.util.StringTokenizer;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class WordCount {

  public static class TokenizerMapper extends Mapper<Object, Text, Text, IntWritable> {

    private final static IntWritable one = new IntWritable(1);
    private Text word = new Text();

    public void map(Object key, Text value, Context context) throws IOException, InterruptedException {
      StringTokenizer itr = new StringTokenizer(value.toString());
      while (itr.hasMoreTokens()) {
        word.set(itr.nextToken());
        context.write(word, one);
      }
    }
  }

  public static class IntSumReducer extends Reducer<Text, IntWritable, Text, IntWritable> {
    private IntWritable result = new IntWritable();

    public void reduce(Text key, Iterable<IntWritable> values, Context context)
        throws IOException, InterruptedException {
      int sum = 0;
      for (IntWritable val : values) {
        sum += val.get();
      }
      result.set(sum);
      context.write(key, result);
    }
  }

  public static void main(String[] args) throws Exception {
    Configuration conf = new Configuration();
    Job job = Job.getInstance(conf, "word count");
    job.setJarByClass(WordCount.class);
    job.setMapperClass(TokenizerMapper.class);
    job.setCombinerClass(IntSumReducer.class);
    job.setReducerClass(IntSumReducer.class);
    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(IntWritable.class);
    FileInputFormat.addInputPath(job, new Path(args[0]));
    FileOutputFormat.setOutputPath(job, new Path(args[1]));
    System.exit(job.waitForCompletion(true) ? 0 : 1);
  }
}
````
### To Compile
bin/hadoop com.sun.tools.javac.Main WordCount.java

### Create Jar
jar cf wc.jar WordCount*.class

### Run program
bin/hadoop jar wc.jar WordCount /user/joe/wordcount/input /user/joe/wordcount/output

## WordCount2
````
import java.io.IOException;
import java.util.StringTokenizer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.GenericOptionsParser;


public class WordCount2 {
    public static void main(String [] args) throws Exception
    {
        Configuration conf=new Configuration();
        String[] files=new GenericOptionsParser(conf,args).getRemainingArgs();
        Path input=new Path(files[0]);
        Path output=new Path(files[1]);

        @SuppressWarnings("deprecation")
        Job job=new Job(conf,"word count");
        job.setJarByClass(WordCount2.class);
        job.setMapperClass(MapWordCount.class);
        job.setReducerClass(WordCountReduction.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);
        FileInputFormat.addInputPath(job, input);
        FileOutputFormat.setOutputPath(job, output);
        System.exit(job.waitForCompletion(true)?0:1);
    }
    public static class MapWordCount extends Mapper<LongWritable, Text, Text, IntWritable>{
        public void map(LongWritable key, Text value, Context con) throws IOException, InterruptedException
        {
            String line = nopunct(value.toString());
            String palabra2=new String();
            String palabra=new String();

            StringTokenizer itr = new StringTokenizer(line);

//          Inicializando palabra y palabra2.
            if (itr.hasMoreTokens()) {
                palabra = itr.nextToken();
                palabra2 = palabra;
            }


//          Al incio del while palabra2 es puesta con palabra y concatenada con su palabra siguiente.
            while (itr.hasMoreTokens())
            {
                palabra = palabra2;
                palabra2 = itr.nextToken();;
                palabra = palabra+" "+palabra2;

                Text outputKey = new Text(palabra.toLowerCase());
                IntWritable outputValue = new IntWritable(1);
                con.write(outputKey, outputValue);

//          AL final de cada linea solo tomara la ultima palabra como key
                if (!itr.hasMoreTokens())
                {
                    outputKey.set(palabra2.toLowerCase());
                    con.write(outputKey, outputValue);
                }
            }
        }
        public static String nopunct(String s) {
            Pattern pattern = Pattern.compile("[^0-9 a-z A-Z]");
            Matcher matcher = pattern.matcher(s);
            String number = matcher.replaceAll(" ");
            return number;
        }
    }
    public static class WordCountReduction extends Reducer<Text, IntWritable, Text, IntWritable>
    {
        public void reduce(Text word, Iterable<IntWritable> values, Context con) throws IOException, InterruptedException
        {
            int sum = 0;
            for(IntWritable value : values)
            {
                sum += value.get();
            }
            con.write(word, new IntWritable(sum));
        }
    }
}
````

## Results

### WordCount
````
como	14
estas	13
estas,guillermo	1
guillermo	3
guillermo,	1
hey	23
hey,	3
hola	16
mundo	14
mundo,	1
````
### WordCount2
````
applicant tracker	1
application	2
application 0	1
application been	1
application design	1
application development	10
application engineering	1
application for	2
application hosting	1
application tool	1
application virtualization	1
applications	4
applications and	1
applications are	1
applications can	1
applications services	1
applications starts	1
apply advanced	1
apply for	1
apply predefined	1
apply to	1
applying early	1
appreciated for	2
apprentices	1
apprenticeship startup	1
approach	1
approach to	1
approaching cs	1
approvals	1
approved	2
approved flash	1
approved for	2
approved texas	1
apps	7
apps a	1
apps amid	1
apps appstore	1
apps auto	1
apps behind	1
apps do	1
apps eventually	1
apps field	1
apps for	7
apps gets	1
apps gps	1
````
## Conclusiones
    • Implementamos hadoop en single node.
    • El proyecto fue dividido en dos archivos de java:
	Uno para contar palabras
	Uno para contar pares de palabras
    • Se utilizo el mismo data set en los dos incisos del proyecto
    • Adquirimos conocimientos sobre la implementación de hadoop en clusters.