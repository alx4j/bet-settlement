package nda.homework.bet;

/**
 * Internal settlement lifecycle for a stored bet.
 *
 * <p>This field is not part of the original assignment input model; it is implementation state used
 * to keep settlement idempotent and to support claim/release during asynchronous processing.</p>
 */
public enum BetState {
    UNSETTLED,
    SETTLING,
    SETTLED
}
