package com.central.station.bitcask.storage;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class SegmentManager {
    private final Path storageDir;
    private final long maxSegmentSize;
    private final ConcurrentHashMap<Integer, Segment> segments = new ConcurrentHashMap<>();

    private Segment activeSegment;
    private int latestFileId = -1;

    public SegmentManager(Path storageDir, long maxSegmentSize) throws IOException {
        this.storageDir = storageDir;
        this.maxSegmentSize = maxSegmentSize;

        // Load existing segments from disk
        loadExistingSegments();
    }

    // scans the directory for existing segment files during startup.
    private void loadExistingSegments() throws IOException {
        try (Stream<Path> paths = Files.list(storageDir)) {
            List<Path> segmentFiles = paths
                    .filter(p -> p.getFileName().toString().startsWith("segment_") && p.toString().endsWith(".dat"))
                    .sorted(Comparator.comparing(Path::getFileName))
                    .collect(Collectors.toList());

            for (Path p : segmentFiles) {
                int fileId = Integer.parseInt(p.getFileName().toString().substring(8, 13));
                segments.put(fileId, new Segment(storageDir, fileId));
                latestFileId = Math.max(latestFileId, fileId);
            }
        }
        
        // If directory is empty, initialize the first file
        if (latestFileId == -1) {
            latestFileId = 0;
            segments.put(latestFileId, new Segment(storageDir, latestFileId));
        }
        
        // The file with the highest ID becomes the active writer
        activeSegment = segments.get(latestFileId);
    }


    //check if the incoming write will breach the size limit. if so, create new segment and update activeSegment
    public void rollOverIfNeeded(long incomingRecordSize) throws IOException {
        if(activeSegment.getSize() + incomingRecordSize > maxSegmentSize){
            activeSegment = createNewSegment();
        }
    }

    public synchronized Segment createNewSegment() throws IOException {
        latestFileId++;
        Segment newSegment = new Segment(storageDir, latestFileId);
        segments.put(latestFileId, newSegment);
        return newSegment;
    }

    public List<Segment> getImmutableSegments() {
        return segments.values().stream()
                .filter(s -> s.getFileId() != activeSegment.getFileId())
                .collect(Collectors.toList());
    }

    // // Safely deletes old segments after compaction
    // public void deleteSegment(int fileId) throws IOException {
    //     Segment seg = segments.remove(fileId);
    //     if (seg != null) {
    //         seg.close();
    //         Files.deleteIfExists(seg.getFilePath());
    //         Files.deleteIfExists(seg.getFilePath().resolveSibling(String.format("segment_%05d.hint", fileId)));
    //     }
    // }

    public Segment getActiveSegment() {
        return activeSegment;
    }

    public Segment getSegment(int fileId) {
        return segments.get(fileId);
    }

    public List<Segment> getAllSegmentsOrdered() {
        return segments.values().stream()
                .sorted(Comparator.comparingInt(Segment::getFileId))
                .collect(Collectors.toList());
    }

}
