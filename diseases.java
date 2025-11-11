import java.io.IOException;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class DiseaseTrendJob {

    
    public static class DiseaseMapper extends Mapper<Object, Text, Text, IntWritable> {
        private final static IntWritable ONE = new IntWritable(1);
        private Text outKey = new Text;
        private DateTimeFormatter[] parsers = new DateTimeFormatter[] {
            DateTimeFormatter.ISO_LOCAL_DATE,
            DateTimeFormatter.ofPattern("M/d/yyyy"),
            DateTimeFormatter.ofPattern("MM/dd/yyyy")
        };

        @Override
        protected void map(Object key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty()) return;

            // Simple CSV split (works if fields have no embedded commas). If your CSV has quotes/commas, use a CSV parser.
            String[] cols = line.split(",", -1);
        
            if (cols.length < 4) return;

            String dateStr = cols[1].trim();
            String disease = cols[3].trim();
            if (disease.isEmpty() || dateStr.isEmpty()) return;

            // normalize disease key
            disease = disease.replaceAll("\\s+", "_").toUpperCase();

            // parse date into YYYY-MM (month bucket)
            String yearMonth = parseToYearMonth(dateStr);
            if (yearMonth == null) return;

            outKey.set(disease + "\t" + yearMonth);
            context.write(outKey, ONE);
        }

        private String parseToYearMonth(String d) {
            for (DateTimeFormatter f : parsers) {
                try {
                    LocalDate ld = LocalDate.parse(d, f);
                    return String.format("%04d-%02d", ld.getYear(), ld.getMonthValue());
                } catch (DateTimeParseException ignored) {}
            }
            // fallback: try first 7 chars if already YYYY-MM...
            if (d.length() >= 7 && d.charAt(4) == '-') {
                try {
                    return d.substring(0, 7);
                } catch (Exception e) { return null; }
            }
            return null;
        }
    }

    // Combiner & Reducer: sum counts for each disease×month
    public static class SumReducer extends Reducer<Text, IntWritable, Text, IntWritable> {
        private IntWritable outVal = new IntWritable();

        @Override
        protected void reduce(Text key, Iterable<IntWritable> values, Context context)
                throws IOException, InterruptedException {
            int sum = 0;
            for (IntWritable v : values) sum += v.get();
            outVal.set(sum);
            context.write(key, outVal);
        }
    }

    // Driver
    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: DiseaseTrendJob <input path> <output path>");
            System.exit(-1);
        }
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Disease Trends by Month");
        job.setJarByClass(DiseaseTrendJob.class);

        job.setMapperClass(DiseaseMapper.class);
        job.setCombinerClass(SumReducer.class);
        job.setReducerClass(SumReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
