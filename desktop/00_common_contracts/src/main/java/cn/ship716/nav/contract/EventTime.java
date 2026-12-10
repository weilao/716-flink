package cn.ship716.nav.contract;



import java.math.BigDecimal;

import java.math.BigInteger;



public final class EventTime {

    private static final BigDecimal MICROS_PER_SECOND = BigDecimal.valueOf(1_000_000L);

    private EventTime() {}



    public static long secondsToMicros(String decimalSeconds) {

        return new BigDecimal(decimalSeconds).multiply(MICROS_PER_SECOND).toBigIntegerExact().longValueExact();

    }



    public static BigInteger decimalSecondsToMicros(String decimalSeconds) {

        return new BigDecimal(decimalSeconds).multiply(MICROS_PER_SECOND).toBigIntegerExact();

    }

}

