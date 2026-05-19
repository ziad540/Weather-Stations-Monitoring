package com.central.station.bitcask;

// Extending RuntimeException means callers aren't strictly forced to catch it,
public class DatabaseException extends RuntimeException {
    public DatabaseException(String message, Throwable cause) {
        super(message, cause);
    }
}