package com.central.station.archiver;

import org.junit.jupiter.api.Test;
import java.io.File;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ParquetArchiverTest {
    @Test
    public void testArchiver() throws Exception {
        String testPath = "target/parquet_test_output";
        File dir = new File(testPath);
        if (dir.exists()) {
            for (File f : dir.listFiles()) f.delete();
        }
        
        ParquetArchiver archiver = new ParquetArchiver(testPath);
        
        // Add one record
        archiver.processRecord("station_1", System.currentTimeMillis() / 1000, 25.5, 60.0, "OK");
        
        // Add MAX_BATCH_SIZE - 1 more records to trigger flush
        for (int i = 0; i < 9999; i++) {
            archiver.processRecord("station_1", System.currentTimeMillis() / 1000, 25.5, 60.0, "OK");
        }
        
        assertTrue(dir.exists(), "Parquet output directory should be created");
        assertTrue(dir.listFiles().length > 0, "Parquet files should be generated");
    }
}
