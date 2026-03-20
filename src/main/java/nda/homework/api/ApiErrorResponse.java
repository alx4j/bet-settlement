package nda.homework.api;

import java.util.List;

/**
 * Standard API error response for validation and publish failures.
 *
 * @param code    stable error code
 * @param message top-level error message
 * @param details field-level or contextual details
 */
public record ApiErrorResponse(
        String code,
        String message,
        List<String> details
) {
}
