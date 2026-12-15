package dev.shippulse.shipment;

import java.security.SecureRandom;

/**
 * Tracking numbers look like {@code SP4829173056} : "SP", 9 random digits and a Luhn check digit,
 * so a mistyped number is rejected without a database lookup.
 */
public final class TrackingNumbers {

    private static final SecureRandom RANDOM = new SecureRandom();
    private static final String PREFIX = "SP";

    private TrackingNumbers() {
    }

    public static String next() {
        StringBuilder digits = new StringBuilder(10);
        for (int i = 0; i < 9; i++) digits.append(RANDOM.nextInt(10));
        return PREFIX + digits + checkDigit(digits);
    }

    public static boolean isValid(String value) {
        if (value == null || value.length() != 12 || !value.startsWith(PREFIX)) return false;
        String digits = value.substring(2);
        if (!digits.chars().allMatch(Character::isDigit)) return false;
        return checkDigit(digits.substring(0, 9)) == digits.charAt(9) - '0';
    }

    static int checkDigit(CharSequence payload) {
        int sum = 0;
        boolean doubleIt = true; // rightmost payload digit is doubled when the check digit is appended
        for (int i = payload.length() - 1; i >= 0; i--) {
            int d = payload.charAt(i) - '0';
            if (doubleIt) {
                d *= 2;
                if (d > 9) d -= 9;
            }
            sum += d;
            doubleIt = !doubleIt;
        }
        return (10 - sum % 10) % 10;
    }
}
