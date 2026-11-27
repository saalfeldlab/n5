package org.janelia.saalfeldlab.n5;

import static org.janelia.saalfeldlab.n5.N5Asserts.assertIOError;
import static org.janelia.saalfeldlab.n5.N5KeyValueReader.ATTRIBUTES_JSON;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import org.janelia.saalfeldlab.n5.N5Exception.N5JsonParseException;
import org.janelia.saalfeldlab.n5.N5Path.N5DirectoryPath;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;

/**
 * Tests the {@link ContainerDialect} contract for {@link N5Dialect} on the
 * file system, with and without metadata caching.
 * <p>
 * Every read is done twice, so that with caching the second read checks
 * what (if anything) the first read cached.
 */
@RunWith(Parameterized.class)
public class N5DialectTest {

	@Parameters(name = "cacheMeta={0}")
	public static Collection<Object[]> parameters() {

		return Arrays.asList(new Object[][]{{false}, {true}});
	}

	@Parameter
	public boolean cacheMeta;

	@Rule
	public final TemporaryFolder tmp = new TemporaryFolder();

	private Path root;

	private N5FSWriter n5;

	private ContainerDialect dialect;

	@Before
	public void setUp() throws IOException {

		root = tmp.getRoot().toPath();
		n5 = new N5FSWriter(root.toString(), cacheMeta);
		dialect = n5.getContainerDialect();
	}

	@After
	public void tearDown() {

		n5.close();
	}

	private void writeAttributesFile(final String group, final String content) throws IOException {

		Files.createDirectories(root.resolve(group));
		Files.write(root.resolve(group).resolve(ATTRIBUTES_JSON), content.getBytes(StandardCharsets.UTF_8));
	}

	/**
	 * A path that is not a group or dataset (it does not exist, or is a
	 * regular file, or is underneath one) has no attributes: {@code null}.
	 */
	@Test
	public void testGetAttributesOfNonNode() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String path : new String[]{"missing", "missing/deeper", "afile", "afile/deeper"})
				assertNull(path, dialect.getAttributes(N5DirectoryPath.of(path)));
	}

	/**
	 * In N5, every directory is a group. A group without attributes file has
	 * empty attributes.
	 */
	@Test
	public void testGetAttributesWithoutAttributesFile() throws IOException {

		Files.createDirectories(root.resolve("noattrs"));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			assertEquals(new JsonObject(), dialect.getAttributes(N5DirectoryPath.of("noattrs")));
	}

	@Test
	public void testGetAttributes() throws IOException {

		final String group = "object";
		final String content = "{\"a\":1}";
		writeAttributesFile(group, content);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			assertEquals(JsonParser.parseString(content), dialect.getAttributes(N5DirectoryPath.of(group)));
	}

	/**
	 * An attributes file that exists but cannot be read is an IO error.
	 */
	@Test
	public void testGetAttributesUnreadable() throws IOException {

		Files.createDirectories(root.resolve("attrsIsDir").resolve(ATTRIBUTES_JSON));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			assertIOError(() -> dialect.getAttributes(N5DirectoryPath.of("attrsIsDir")));
	}

	/**
	 * Attributes that cannot be parsed as json (including an empty attributes
	 * file), or are json but not an object, are a parse error.
	 */
	@Test
	public void testGetAttributesMalformed() throws IOException {

		final String[][] malformed = {
				{"malformed", "{ not json"},
				{"empty", ""},
				{"array", "[1,2]"},
				{"primitive", "42"},
				{"jsonnull", "null"}};
		for (final String[] c : malformed)
			writeAttributesFile(c[0], c[1]);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String[] c : malformed)
				assertThrows(c[0], N5JsonParseException.class, () -> dialect.getAttributes(N5DirectoryPath.of(c[0])));
	}
}
