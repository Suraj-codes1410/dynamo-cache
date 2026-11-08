package com.cache.core.hlc;

/**
 * Time provider interface allowing production execution to use real wall-clock time
 * while unit tests use deterministic, simulated time without Thread.sleep().
 */
public interface Clock {

    /**
     * Returns the current time in Unix epoch milliseconds.
     */
    long currentTimeMillis();    // abstract method which  Any class implementing Clock must provide its implementation

    /**
     * Default system wall-clock implementation.
     */
    Clock SYSTEM = System::currentTimeMillis;
}
