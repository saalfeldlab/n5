package org.janelia.saalfeldlab.n5;

import static org.junit.Assert.assertThrows;

import org.janelia.saalfeldlab.n5.N5Exception.N5IOException;
import org.janelia.saalfeldlab.n5.N5Exception.N5NoSuchKeyException;
import org.junit.function.ThrowingRunnable;

/**
 * Assertions shared by tests of storage and hierarchy layers.
 */
final class N5Asserts {

	private N5Asserts() {}

	/**
	 * Asserts that {@code runnable} throws an {@link N5IOException} that is
	 * not a {@link N5NoSuchKeyException}, that is, an IO error rather than a
	 * missing key.
	 */
	static void assertIOError(final ThrowingRunnable runnable) {

		assertIOError(null, runnable);
	}

	/**
	 * Asserts that {@code runnable} throws an {@link N5IOException} that is
	 * not a {@link N5NoSuchKeyException}, that is, an IO error rather than a
	 * missing key.
	 */
	static void assertIOError(final String message, final ThrowingRunnable runnable) {

		final N5IOException e = assertThrows(message, N5IOException.class, runnable);
		// NB: chain e as the cause, so the log shows the underlying exception
		if (e instanceof N5NoSuchKeyException)
			throw new AssertionError((message == null ? "" : message + ": ")
					+ "expected an IO error, not a missing key: " + e, e);
	}
}
