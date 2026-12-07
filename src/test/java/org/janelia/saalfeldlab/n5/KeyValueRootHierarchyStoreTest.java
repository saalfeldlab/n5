package org.janelia.saalfeldlab.n5;

import static org.janelia.saalfeldlab.n5.N5Asserts.assertIOError;
import static org.janelia.saalfeldlab.n5.N5KeyValueReader.ATTRIBUTES_JSON;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;

import com.google.gson.Gson;
import com.google.gson.JsonParser;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.function.UnaryOperator;
import org.janelia.saalfeldlab.n5.N5Exception.N5JsonParseException;
import org.janelia.saalfeldlab.n5.N5Path.N5DirectoryPath;
import org.janelia.saalfeldlab.n5.cache.HierarchyCache;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameter;
import org.junit.runners.Parameterized.Parameters;

/**
 * Tests reading attributes files with {@link KeyValueRootHierarchyStore} on a
 * {@link FileSystemKeyValueRoot}, with and without {@link HierarchyCache} on
 * top.
 * <p>
 * Every read is done twice, so that with {@code HierarchyCache} the second
 * read checks what (if anything) the first read cached.
 */
@RunWith(Parameterized.class)
public class KeyValueRootHierarchyStoreTest {

	@Parameters(name = "{0}")
	public static Collection<Object[]> parameters() {

		return Arrays.asList(new Object[][]{
				{"uncached", (UnaryOperator<HierarchyStore>)store -> store},
				{"HierarchyCache", (UnaryOperator<HierarchyStore>)HierarchyCache::new}
		});
	}

	@Parameter(0)
	public String name;

	@Parameter(1)
	public UnaryOperator<HierarchyStore> wrap;

	@Rule
	public final TemporaryFolder tmp = new TemporaryFolder();

	private final Gson gson = new Gson();

	private Path root;

	private HierarchyStore store;

	@Before
	public void setUp() throws IOException {

		root = tmp.getRoot().toPath();
		store = wrap.apply(new KeyValueRootHierarchyStore(new FileSystemKeyValueRoot(root.toString())));
	}

	private void writeAttributesFile(final String group, final String content) throws IOException {

		Files.createDirectories(root.resolve(group));
		Files.write(root.resolve(group).resolve(ATTRIBUTES_JSON), content.getBytes(StandardCharsets.UTF_8));
	}

	private void assertMissing(final String group) {

		// NB: Every read is done twice, so that with HierarchyCache the
		// second read checks what (if anything) the first read cached.
		for (int i = 0; i < 2; i++) {
			assertNull(group, store.readAttributesJson(N5DirectoryPath.of(group), ATTRIBUTES_JSON, gson));
		}
	}

	private void assertParseError(final String group) {

		for (int i = 0; i < 2; i++) {
			assertThrows(group, N5JsonParseException.class,
					() -> store.readAttributesJson(N5DirectoryPath.of(group), ATTRIBUTES_JSON, gson));
		}
	}

	/**
	 * A missing attributes file reads as {@code null}: the group does not
	 * exist, is a regular file (or underneath one), or has no attributes file.
	 */
	@Test
	public void testMissingAttributesFile() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		Files.createDirectories(root.resolve("noattrs"));
		for (final String group : new String[]{"missing", "missing/deeper", "afile", "afile/deeper", "noattrs"})
			assertMissing(group);
	}

	/**
	 * An attributes file that exists but cannot be read is an IO error, not a
	 * missing file.
	 */
	@Test
	public void testUnreadableAttributesFile() throws IOException {

		Files.createDirectories(root.resolve("attrsIsDir").resolve(ATTRIBUTES_JSON));
		for (int i = 0; i < 2; i++)
			assertIOError(() -> store.readAttributesJson(N5DirectoryPath.of("attrsIsDir"), ATTRIBUTES_JSON, gson));
	}

	/**
	 * An attributes file that cannot be parsed as json is a parse error.
	 */
	@Test
	public void testMalformedAttributesFile() throws IOException {

		writeAttributesFile("malformed", "{ not json");
		writeAttributesFile("truncated", "{\"a\": 1, \"b\"");
		writeAttributesFile("trailing", "{\"a\": 1} garbage");
		for (final String group : new String[]{"malformed", "truncated", "trailing"})
			assertParseError(group);
	}

	/**
	 * An empty (or whitespace-only) attributes file cannot be parsed as json,
	 * and must not be confused with a missing attributes file.
	 */
	@Test
	public void testEmptyAttributesFile() throws IOException {

		writeAttributesFile("empty", "");
		writeAttributesFile("whitespace", " \n\t");
		for (final String group : new String[]{"empty", "whitespace"})
			assertParseError(group);
	}

	/**
	 * {@link HierarchyStore#readAttributesJson} returns any json value as is.
	 * (Requiring a json object is up to the caller, see {@link
	 * GsonUtils#asJsonObject}.)
	 */
	@Test
	public void testNonObjectAttributesFile() throws IOException {

		final String[][] nonObjects = {{"array", "[1,2]"}, {"primitive", "42"}, {"jsonnull", "null"}};
		for (final String[] c : nonObjects)
			writeAttributesFile(c[0], c[1]);
		writeAttributesFile("object", "{\"a\":1}");

		for (int i = 0; i < 2; i++) {
			for (final String[] c : nonObjects) {
				final N5DirectoryPath path = N5DirectoryPath.of(c[0]);
				assertEquals(c[0], JsonParser.parseString(c[1]), store.readAttributesJson(path, ATTRIBUTES_JSON, gson));
			}
			final N5DirectoryPath object = N5DirectoryPath.of("object");
			assertEquals(JsonParser.parseString("{\"a\":1}"), store.readAttributesJson(object, ATTRIBUTES_JSON, gson));
		}
	}
}
