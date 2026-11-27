package org.janelia.saalfeldlab.n5;

import static org.janelia.saalfeldlab.n5.N5Asserts.assertIOError;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import org.janelia.saalfeldlab.n5.N5Exception.N5NoSuchKeyException;
import org.janelia.saalfeldlab.n5.N5Path.N5DirectoryPath;
import org.janelia.saalfeldlab.n5.N5Path.N5FilePath;
import org.janelia.saalfeldlab.n5.readdata.VolatileReadData;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Tests how {@link FileSystemKeyValueRoot} reports missing paths ({@link
 * N5NoSuchKeyException}) and IO errors ({@code N5IOException}), see the
 * {@link KeyValueRoot} class javadoc.
 */
public class FileSystemKeyValueRootTest {

	@Rule
	public final TemporaryFolder tmp = new TemporaryFolder();

	private Path root;

	private FileSystemKeyValueRoot kvr;

	@Before
	public void setUp() throws IOException {

		root = tmp.getRoot().toPath();
		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		Files.createDirectories(root.resolve("dir/sub"));
		kvr = new FileSystemKeyValueRoot(root.toString());
	}

	/**
	 * Reads all bytes at {@code path}. ({@link KeyValueRoot#createReadData}
	 * may defer reporting a missing key until the data is materialized.)
	 */
	private byte[] read(final String path) {

		try (final VolatileReadData readData = kvr.createReadData(N5FilePath.of(path))) {
			return readData.allBytes();
		}
	}

	/**
	 * A key that does not exist, or whose parent is not a directory, is
	 * reported as {@link N5NoSuchKeyException}. Reading a directory as a key
	 * is an IO error.
	 */
	@Test
	public void testReadMissingKey() {

		assertArrayEquals(new byte[]{1, 2, 3}, read("afile"));
		for (final String path : new String[]{"missing", "missing/deeper", "afile/deeper", "afile/deeper/deepest"})
			assertThrows(path, N5NoSuchKeyException.class, () -> read(path));
		assertIOError(() -> read("dir"));
	}

	/**
	 * {@link FileSystemKeyValueRoot#size} reports a missing key as {@link
	 * N5NoSuchKeyException}, including a key underneath a regular file.
	 */
	@Test
	public void testSizeOfMissingKey() {

		assertEquals(3, kvr.size(N5FilePath.of("afile")));
		for (final String path : new String[]{"missing", "missing/deeper", "afile/deeper"})
			assertThrows(path, N5NoSuchKeyException.class, () -> kvr.size(N5FilePath.of(path)));
	}

	/**
	 * {@link FileSystemKeyValueRoot#listDirectories} reports a path that is
	 * not a directory (missing, a regular file, or underneath a regular file)
	 * as {@link N5NoSuchKeyException}, consistent with {@code isDirectory}
	 * returning {@code false}.
	 */
	@Test
	public void testListDirectoriesOfNonDirectory() {

		assertArrayEquals(new String[]{"sub"}, kvr.listDirectories(N5DirectoryPath.of("dir")));
		for (final String path : new String[]{"missing", "missing/deeper", "afile", "afile/deeper"}) {
			assertFalse(path, kvr.isDirectory(N5DirectoryPath.of(path)));
			assertThrows(path, N5NoSuchKeyException.class, () -> kvr.listDirectories(N5DirectoryPath.of(path)));
		}
	}

	/**
	 * Symbolic links are followed: a link to a directory is a directory, a
	 * link to a file is a file, and a dangling link is missing. A symbolic
	 * link loop cannot be resolved, so accessing it is an IO error, not a
	 * missing key.
	 */
	@Test
	public void testSymbolicLinks() throws IOException {

		try {
			Files.createSymbolicLink(root.resolve("linkToDir"), root.resolve("dir"));
			Files.createSymbolicLink(root.resolve("linkToFile"), root.resolve("afile"));
			Files.createSymbolicLink(root.resolve("dangling"), root.resolve("nowhere"));
			Files.createSymbolicLink(root.resolve("loop"), root.resolve("loop"));
		} catch (final IOException | UnsupportedOperationException e) {
			// e.g., Windows without the privilege to create symbolic links
			Assume.assumeNoException(e);
		}

		assertArrayEquals(new String[]{"sub"}, kvr.listDirectories(N5DirectoryPath.of("linkToDir")));

		assertArrayEquals(new byte[]{1, 2, 3}, read("linkToFile"));
		assertEquals(3, kvr.size(N5FilePath.of("linkToFile")));
		assertThrows(N5NoSuchKeyException.class, () -> kvr.listDirectories(N5DirectoryPath.of("linkToFile")));

		assertThrows(N5NoSuchKeyException.class, () -> read("dangling"));
		assertThrows(N5NoSuchKeyException.class, () -> kvr.size(N5FilePath.of("dangling")));
		assertThrows(N5NoSuchKeyException.class, () -> kvr.listDirectories(N5DirectoryPath.of("dangling")));

		for (final String path : new String[]{"linkToFile/deeper", "dangling/deeper"}) {
			assertThrows(path, N5NoSuchKeyException.class, () -> read(path));
			assertThrows(path, N5NoSuchKeyException.class, () -> kvr.size(N5FilePath.of(path)));
		}

		for (final String path : new String[]{"loop", "loop/deeper"}) {
			assertIOError(path, () -> read(path));
			assertIOError(path, () -> kvr.size(N5FilePath.of(path)));
			assertIOError(path, () -> kvr.listDirectories(N5DirectoryPath.of(path)));
		}
	}

	/**
	 * If access to a directory is denied, reading underneath it is an IO
	 * error, not a missing key. (Skipped where permissions cannot be
	 * restricted, e.g. on Windows or when running as root.)
	 */
	@Test
	public void testAccessDeniedIsNotMissing() throws IOException {

		final Path locked = root.resolve("locked");
		Files.createDirectories(locked.resolve("sub"));
		try {
			Files.setPosixFilePermissions(locked, PosixFilePermissions.fromString("---------"));
		} catch (final UnsupportedOperationException e) {
			Assume.assumeNoException(e);
		}
		try {
			Assume.assumeFalse("permissions are not enforced", Files.isReadable(locked));
			for (final String path : new String[]{"locked/x", "locked/sub/x", "locked/missing/x"}) {
				assertIOError(path, () -> read(path));
				assertIOError(path, () -> kvr.size(N5FilePath.of(path)));
			}
			for (final String path : new String[]{"locked", "locked/sub", "locked/missing"})
				assertIOError(path, () -> kvr.listDirectories(N5DirectoryPath.of(path)));
		} finally {
			// restore, so that the TemporaryFolder can be deleted
			Files.setPosixFilePermissions(locked, PosixFilePermissions.fromString("rwx------"));
		}
	}
}
