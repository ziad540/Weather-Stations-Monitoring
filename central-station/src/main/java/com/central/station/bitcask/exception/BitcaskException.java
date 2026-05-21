package com.central.station.bitcask.exception;

// Extending RuntimeException means callers aren't strictly forced to catch it,
public class BitcaskException extends RuntimeException {

    public BitcaskException(String message, Throwable cause) {
        super(message, cause);
    }
}
