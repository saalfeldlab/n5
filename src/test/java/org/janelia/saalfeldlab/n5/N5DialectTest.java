package org.janelia.saalfeldlab.n5;

import static org.janelia.saalfeldlab.n5.N5Asserts.assertIOError;
import static org.janelia.saalfeldlab.n5.N5KeyValueReader.ATTRIBUTES_JSON;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.janelia.saalfeldlab.n5.N5Exception.N5ClassCastException;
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

	private static final String VALID_DATASET = "\"dimensions\":[10,20],\"blockSize\":[5,5],\"dataType\":\"uint8\"";

	private static String dataset(final String compression) {

		return "{" + VALID_DATASET + "," + compression + "}";
	}

	@Test
	public void testGetDatasetAttributes() throws IOException {

		writeAttributesFile("current", dataset("\"compression\":{\"type\":\"gzip\"}"));
		writeAttributesFile("version0", dataset("\"compressionType\":\"gzip\""));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final String path : new String[]{"current", "version0"}) {
				final DatasetAttributes attributes = dialect.getDatasetAttributes(N5DirectoryPath.of(path));
				assertArrayEquals(path, new long[]{10, 20}, attributes.getDimensions());
				assertArrayEquals(path, new int[]{5, 5}, attributes.getBlockSize());
				assertEquals(path, DataType.UINT8, attributes.getDataType());
				assertEquals(path, 1, attributes.getDataCodecInfos().length);
				assertTrue(path, attributes.getDataCodecInfos()[0] instanceof GzipCompression);
			}
		}
	}

	/**
	 * A path that is not a dataset (it does not exist, is a regular file, or
	 * a group without the mandatory dataset attributes) returns {@code null}.
	 */
	@Test
	public void testGetDatasetAttributesOfNonDataset() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		Files.createDirectories(root.resolve("noattrs"));
		writeAttributesFile("group", "{\"foo\":1}");
		writeAttributesFile("noCompression", "{" + VALID_DATASET + "}");
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String path : new String[]{"missing", "afile", "afile/deeper", "noattrs", "group", "noCompression"})
				assertNull(path, dialect.getDatasetAttributes(N5DirectoryPath.of(path)));
	}

	/**
	 * Dataset attributes that cannot be read are an IO error.
	 */
	@Test
	public void testGetDatasetAttributesUnreadable() throws IOException {

		Files.createDirectories(root.resolve("attrsIsDir").resolve(ATTRIBUTES_JSON));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			assertIOError(() -> dialect.getDatasetAttributes(N5DirectoryPath.of("attrsIsDir")));
	}

	/**
	 * Attributes that cannot be parsed as json, or are json but not an object,
	 * or have the mandatory dataset attributes with invalid values are a
	 * parse error. (A corrupt dataset is not reported as a missing one.)
	 */
	@Test
	public void testGetDatasetAttributesMalformed() throws IOException {

		final String raw = "\"compression\":{\"type\":\"raw\"}";
		final String[][] malformed = {
				{"malformed", "{ not json"},
				{"empty", ""},
				{"array", "[1,2]"},
				{"primitive", "42"},
				{"jsonnull", "null"},
				{"dimsNull", "{\"dimensions\":null,\"blockSize\":[5,5],\"dataType\":\"uint8\"," + raw + "}"},
				{"dimsString", "{\"dimensions\":\"abc\",\"blockSize\":[5,5],\"dataType\":\"uint8\"," + raw + "}"},
				{"dimsNegative", "{\"dimensions\":[-10,20],\"blockSize\":[5,5],\"dataType\":\"uint8\"," + raw + "}"},
				{"rankMismatch", "{\"dimensions\":[10,20,30],\"blockSize\":[5,5],\"dataType\":\"uint8\"," + raw + "}"},
				{"blockSizeZero", "{\"dimensions\":[10,20],\"blockSize\":[0,5],\"dataType\":\"uint8\"," + raw + "}"},
				{"dataTypeUnknown", "{\"dimensions\":[10,20],\"blockSize\":[5,5],\"dataType\":\"foo\"," + raw + "}"},
				{"dataTypeObject", "{\"dimensions\":[10,20],\"blockSize\":[5,5],\"dataType\":{}," + raw + "}"},
				{"compressionUnknown", dataset("\"compression\":{\"type\":\"nope\"}")},
				{"compressionNoType", dataset("\"compression\":{}")},
				{"compressionString", dataset("\"compression\":\"gzip\"")},
				{"compressionNull", dataset("\"compression\":null")},
				{"version0Unknown", dataset("\"compressionType\":\"nope\"")},
				{"codecsEmpty", dataset("\"codecs\":[]")},
				{"codecsUnknown", dataset("\"codecs\":[{\"name\":\"nope\"}]")}};
		for (final String[] c : malformed)
			writeAttributesFile(c[0], c[1]);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String[] c : malformed)
				assertThrows(c[0], N5JsonParseException.class, () -> dialect.getDatasetAttributes(N5DirectoryPath.of(c[0])));
	}

	private String readAttributesFile(final String group) throws IOException {

		return new String(Files.readAllBytes(root.resolve(group).resolve(ATTRIBUTES_JSON)), StandardCharsets.UTF_8);
	}

	/**
	 * New attributes (and their parent objects) are added, attributes whose
	 * paths are included are overridden, and all others remain unchanged.
	 */
	@Test
	public void testSetAttributes() throws IOException {

		writeAttributesFile("group", "{\"a\":1,\"b\":{\"c\":2},\"d\":3}");
		Files.createDirectories(root.resolve("noattrs"));
		final Map<String, Object> attributes = new HashMap<>();
		attributes.put("b/e", 4);
		attributes.put("d", "x");
		attributes.put("f/g", true);
		dialect.setAttributes(N5DirectoryPath.of("group"), attributes);
		dialect.setAttributes(N5DirectoryPath.of("noattrs"), Collections.singletonMap("a", 1));
		final JsonObject expectedGroup = JsonParser.parseString("{\"a\":1,\"b\":{\"c\":2,\"e\":4},\"d\":\"x\",\"f\":{\"g\":true}}").getAsJsonObject();
		final JsonObject expectedNoAttrs = JsonParser.parseString("{\"a\":1}").getAsJsonObject();
		assertEquals(expectedGroup, JsonParser.parseString(readAttributesFile("group")));
		assertEquals(expectedNoAttrs, JsonParser.parseString(readAttributesFile("noattrs")));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			assertEquals(expectedGroup, dialect.getAttributes(N5DirectoryPath.of("group")));
			assertEquals(expectedNoAttrs, dialect.getAttributes(N5DirectoryPath.of("noattrs")));
		}
	}

	/**
	 * Attribute path "/" with a value that serializes to a json object
	 * (a JsonObject, a Map, or a plain Java object) replaces all attributes.
	 */
	@Test
	public void testSetAttributesReplaceAll() throws IOException {

		final JsonObject replacement = JsonParser.parseString("{\"b\":2}").getAsJsonObject();
		final Object[] values = {replacement, Collections.singletonMap("b", 2), new B()};
		for (final Object value : values) {
			final String group = value.getClass().getSimpleName();
			writeAttributesFile(group, "{\"a\":1}");
			// NB: read first, so that with caching the old attributes may be cached
			dialect.getAttributes(N5DirectoryPath.of(group));
			dialect.setAttributes(N5DirectoryPath.of(group), Collections.singletonMap("/", value));
			assertEquals(group, replacement, JsonParser.parseString(readAttributesFile(group)));
			// NB: run twice: second iteration may use what the first iteration cached
			for (int i = 0; i < 2; i++)
				assertEquals(group, replacement, dialect.getAttributes(N5DirectoryPath.of(group)));
		}
	}

	private static class B {

		final int b = 2;
	}

	/**
	 * A {@code null} or empty map changes nothing, and does not create an
	 * attributes file.
	 */
	@Test
	public void testSetAttributesEmpty() throws IOException {

		final String content = "{\"a\":1}";
		writeAttributesFile("group", content);
		Files.createDirectories(root.resolve("noattrs"));
		for (final String path : new String[]{"group", "noattrs"}) {
			dialect.setAttributes(N5DirectoryPath.of(path), null);
			dialect.setAttributes(N5DirectoryPath.of(path), Collections.emptyMap());
		}
		assertEquals(content, readAttributesFile("group"));
		assertFalse(Files.exists(root.resolve("noattrs").resolve(ATTRIBUTES_JSON)));
	}

	/**
	 * Setting attributes of a path that is not a group or dataset is an IO
	 * error (also for a {@code null} or empty map), and creates nothing.
	 */
	@Test
	public void testSetAttributesOfNonNode() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		final List<Map<String, ?>> maps = Arrays.asList(Collections.singletonMap("a", 1), Collections.emptyMap(), null);
		for (final String path : new String[]{"missing", "missing/deeper", "afile", "afile/deeper"})
			for (final Map<String, ?> map : maps)
				assertIOError(path, () -> dialect.setAttributes(N5DirectoryPath.of(path), map));
		assertFalse(Files.exists(root.resolve("missing")));
		assertEquals(3, Files.size(root.resolve("afile")));
	}

	/**
	 * Attributes that cannot be read are an IO error.
	 */
	@Test
	public void testSetAttributesUnreadable() throws IOException {

		Files.createDirectories(root.resolve("attrsIsDir").resolve(ATTRIBUTES_JSON));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			assertIOError(() -> dialect.setAttributes(N5DirectoryPath.of("attrsIsDir"), Collections.singletonMap("a", 1)));
	}

	/**
	 * Stored attributes that cannot be parsed as json (including an empty
	 * attributes file), or are json but not an object, are a parse error, and
	 * are not overwritten.
	 */
	@Test
	public void testSetAttributesMalformed() throws IOException {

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
				assertThrows(c[0], N5JsonParseException.class, () -> dialect.setAttributes(N5DirectoryPath.of(c[0]), Collections.singletonMap("a", 1)));
		for (final String[] c : malformed)
			assertEquals(c[0], c[1], readAttributesFile(c[0]));
	}

	/**
	 * Setting attributes such that they would no longer be a json object
	 * throws {@code IllegalArgumentException}, and writes nothing.
	 */
	@Test
	public void testSetAttributesNonObjectRoot() throws IOException {

		final String content = "{\"a\":1}";
		writeAttributesFile("group", content);
		final Object[][] cases = {
				{"/", 42},
				{"/", null},
				{"/", new int[]{1, 2}},
				{"", 42},
				{"[0]", 42}};
		for (final Object[] c : cases) {
			final String message = c[0] + " -> " + c[1];
			assertThrows(message, IllegalArgumentException.class,
					() -> dialect.setAttributes(N5DirectoryPath.of("group"), Collections.singletonMap((String)c[0], c[1])));
			assertEquals(message, content, readAttributesFile("group"));
			assertEquals(message, JsonParser.parseString(content), dialect.getAttributes(N5DirectoryPath.of("group")));
		}
	}

	private void assertAttributesFile(final String message, final String expected, final String group) throws IOException {

		assertEquals(message, JsonParser.parseString(expected), JsonParser.parseString(readAttributesFile(group)));
	}

	/**
	 * Removes a top-level attribute, a nested attribute, an array element
	 * (later elements shift), an attribute whose name needs escaping, and an
	 * attribute addressed with "..". Removing a missing attribute returns
	 * {@code false} and changes nothing.
	 */
	@Test
	public void testRemoveAttribute() throws IOException {

		final String content = "{\"a\":1,\"b\":{\"c\":2,\"d\":3},\"e\":[1,2,3],\"f/g\":4,\"h\":5}";
		final String[][] cases = {
				// attribute path, expected attributes after removal
				{"a", "{\"b\":{\"c\":2,\"d\":3},\"e\":[1,2,3],\"f/g\":4,\"h\":5}"},
				{"b/c", "{\"a\":1,\"b\":{\"d\":3},\"e\":[1,2,3],\"f/g\":4,\"h\":5}"},
				{"e[1]", "{\"a\":1,\"b\":{\"c\":2,\"d\":3},\"e\":[1,3],\"f/g\":4,\"h\":5}"},
				{"f\\/g", "{\"a\":1,\"b\":{\"c\":2,\"d\":3},\"e\":[1,2,3],\"h\":5}"},
				{"b/../h", "{\"a\":1,\"b\":{\"c\":2,\"d\":3},\"e\":[1,2,3],\"f/g\":4}"}};
		for (int k = 0; k < cases.length; k++) {
			final String group = "group" + k;
			final String[] c = cases[k];
			writeAttributesFile(group, content);
			dialect.getAttributes(N5DirectoryPath.of(group)); // NB: with caching, the old attributes may be cached
			assertTrue(c[0], dialect.removeAttribute(N5DirectoryPath.of(group), c[0]));
			assertAttributesFile(c[0], c[1], group);
			// NB: run twice: second iteration may use what the first iteration cached
			for (int i = 0; i < 2; i++)
				assertEquals(c[0], JsonParser.parseString(c[1]), dialect.getAttributes(N5DirectoryPath.of(group)));
		}
		writeAttributesFile("missing", content);
		for (final String attributePath : new String[]{"x", "a/x", "b/x", "e[3]", "e/x"}) {
			assertFalse(attributePath, dialect.removeAttribute(N5DirectoryPath.of("missing"), attributePath));
			assertNull(attributePath, dialect.removeAttribute(N5DirectoryPath.of("missing"), attributePath, Object.class));
		}
		assertEquals(content, readAttributesFile("missing"));
	}

	/**
	 * Removing a typed attribute returns it. An attribute that cannot be read
	 * as the requested type throws {@code N5ClassCastException}, and is not
	 * removed.
	 */
	@Test
	public void testRemoveAttributeTyped() throws IOException {

		final String content = "{\"a\":1,\"b\":\"x\"}";
		writeAttributesFile("group", content);
		dialect.getAttributes(N5DirectoryPath.of("group")); // NB: with caching, the old attributes may be cached
		assertThrows(N5ClassCastException.class, () -> dialect.removeAttribute(N5DirectoryPath.of("group"), "b", Integer.class));
		assertThrows(N5ClassCastException.class, () -> dialect.removeAttribute(N5DirectoryPath.of("group"), "a", int[].class));
		assertEquals(content, readAttributesFile("group"));
		assertEquals(JsonParser.parseString(content), dialect.getAttributes(N5DirectoryPath.of("group")));
		assertEquals((Integer)1, dialect.removeAttribute(N5DirectoryPath.of("group"), "a", Integer.class));
		assertAttributesFile("a", "{\"b\":\"x\"}", "group");
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			assertEquals(JsonParser.parseString("{\"b\":\"x\"}"), dialect.getAttributes(N5DirectoryPath.of("group")));
	}

	/**
	 * A json null is removed. The typed variant returns {@code JsonNull} for
	 * {@code JsonElement} and {@code JsonNull}, and {@code null} for any other
	 * type.
	 */
	@Test
	public void testRemoveAttributeJsonNull() throws IOException {

		final Class<?>[] types = {null, Integer.class, String.class, Object.class, JsonElement.class, JsonNull.class};
		for (final Class<?> type : types) {
			final String group = type == null ? "untyped" : type.getSimpleName();
			writeAttributesFile(group, "{\"a\":null,\"b\":1}");
			dialect.getAttributes(N5DirectoryPath.of(group)); // NB: with caching, the old attributes may be cached
			if (type == null)
				assertTrue(dialect.removeAttribute(N5DirectoryPath.of(group), "a"));
			else
				assertEquals(group, type == JsonElement.class || type == JsonNull.class ? JsonNull.INSTANCE : null,
						dialect.removeAttribute(N5DirectoryPath.of(group), "a", type));
			assertAttributesFile(group, "{\"b\":1}", group);
			// NB: run twice: second iteration may use what the first iteration cached
			for (int i = 0; i < 2; i++)
				assertEquals(group, JsonParser.parseString("{\"b\":1}"), dialect.getAttributes(N5DirectoryPath.of(group)));
		}
	}

	/**
	 * Attribute path "/" (or anything that normalizes to it) removes all
	 * attributes, leaving an empty object. The typed variant returns the
	 * removed attributes.
	 */
	@Test
	public void testRemoveAttributeRoot() throws IOException {

		final String content = "{\"a\":1,\"b\":{\"c\":2}}";
		for (final String attributePath : new String[]{"/", "", "a/.."}) {
			for (final boolean typed : new boolean[]{false, true}) {
				final String group = "group" + attributePath.replaceAll("[/.]", "_") + typed;
				final String message = "\"" + attributePath + "\" typed=" + typed;
				writeAttributesFile(group, content);
				dialect.getAttributes(N5DirectoryPath.of(group)); // NB: with caching, the old attributes may be cached
				if (typed) {
					final Map<?, ?> removed = dialect.removeAttribute(N5DirectoryPath.of(group), attributePath, Map.class);
					assertEquals(message, JsonParser.parseString(content), new Gson().toJsonTree(removed));
				} else
					assertTrue(message, dialect.removeAttribute(N5DirectoryPath.of(group), attributePath));
				assertAttributesFile(message, "{}", group);
				// NB: run twice: second iteration may use what the first iteration cached
				for (int i = 0; i < 2; i++)
					assertEquals(message, new JsonObject(), dialect.getAttributes(N5DirectoryPath.of(group)));
			}
		}
	}

	/**
	 * Removing from a path that is not a group or dataset, or has no
	 * attributes, removes nothing, and creates nothing.
	 */
	@Test
	public void testRemoveAttributeOfNonNode() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		Files.createDirectories(root.resolve("noattrs"));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final String path : new String[]{"missing", "missing/deeper", "afile", "afile/deeper", "noattrs"}) {
				for (final String attributePath : new String[]{"a", "/"}) {
					assertFalse(path, dialect.removeAttribute(N5DirectoryPath.of(path), attributePath));
					assertNull(path, dialect.removeAttribute(N5DirectoryPath.of(path), attributePath, Object.class));
				}
			}
		}
		assertFalse(Files.exists(root.resolve("missing")));
		assertEquals(3, Files.size(root.resolve("afile")));
		assertFalse(Files.exists(root.resolve("noattrs").resolve(ATTRIBUTES_JSON)));
	}

	/**
	 * Attributes that cannot be read are an IO error.
	 */
	@Test
	public void testRemoveAttributeUnreadable() throws IOException {

		Files.createDirectories(root.resolve("attrsIsDir").resolve(ATTRIBUTES_JSON));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final String attributePath : new String[]{"a", "/"}) {
				assertIOError(attributePath, () -> dialect.removeAttribute(N5DirectoryPath.of("attrsIsDir"), attributePath));
				assertIOError(attributePath, () -> dialect.removeAttribute(N5DirectoryPath.of("attrsIsDir"), attributePath, Object.class));
			}
		}
	}

	/**
	 * Stored attributes that cannot be parsed as json (including an empty
	 * attributes file), or are json but not an object, are a parse error, and
	 * are not overwritten (also not when removing "/").
	 */
	@Test
	public void testRemoveAttributeMalformed() throws IOException {

		final String[][] malformed = {
				{"malformed", "{ not json"},
				{"empty", ""},
				{"array", "[1,2]"},
				{"primitive", "42"},
				{"jsonnull", "null"}};
		for (final String[] c : malformed)
			writeAttributesFile(c[0], c[1]);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final String[] c : malformed) {
				for (final String attributePath : new String[]{"a", "/"}) {
					final String message = c[0] + " " + attributePath;
					assertThrows(message, N5JsonParseException.class, () -> dialect.removeAttribute(N5DirectoryPath.of(c[0]), attributePath));
					assertThrows(message, N5JsonParseException.class, () -> dialect.removeAttribute(N5DirectoryPath.of(c[0]), attributePath, Object.class));
				}
			}
		}
		for (final String[] c : malformed)
			assertEquals(c[0], c[1], readAttributesFile(c[0]));
	}

	private static final DatasetAttributes DATASET_ATTRIBUTES = new DatasetAttributes(
			new long[]{10, 20}, new int[]{5, 5}, DataType.UINT8, new GzipCompression());

	private void assertDatasetAttributes(final String message, final N5DirectoryPath path) {

		final DatasetAttributes attributes = dialect.getDatasetAttributes(path);
		assertArrayEquals(message, new long[]{10, 20}, attributes.getDimensions());
		assertArrayEquals(message, new int[]{5, 5}, attributes.getBlockSize());
		assertEquals(message, DataType.UINT8, attributes.getDataType());
		assertTrue(message, attributes.getDataCodecInfos()[0] instanceof GzipCompression);
	}

	/**
	 * Setting dataset attributes replaces the dataset attributes of an
	 * existing dataset. Other attributes are not changed.
	 */
	@Test
	public void testSetDatasetAttributes() throws IOException {

		writeAttributesFile("dataset", "{\"dimensions\":[1],\"blockSize\":[1],\"dataType\":\"int64\",\"compression\":{\"type\":\"raw\"},\"a\":1}");
		// NB: with caching, the old attributes may be cached
		dialect.getDatasetAttributes(N5DirectoryPath.of("dataset"));
		dialect.setDatasetAttributes(N5DirectoryPath.of("dataset"), DATASET_ATTRIBUTES);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			assertDatasetAttributes("dataset", N5DirectoryPath.of("dataset"));
			assertEquals((Integer)1, dialect.getAttribute(N5DirectoryPath.of("dataset"), "a", Integer.class));
		}
	}

	/**
	 * Setting dataset attributes of a path that is not a dataset (it does not
	 * exist, is a regular file, or is a group) is an IO error, and creates or
	 * changes nothing. Attributes that cannot be read are an IO error, too.
	 */
	@Test
	public void testSetDatasetAttributesIOError() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		Files.createDirectories(root.resolve("noattrs"));
		final String groupContent = "{\"a\":1}";
		writeAttributesFile("group", groupContent);
		Files.createDirectories(root.resolve("attrsIsDir").resolve(ATTRIBUTES_JSON));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String path : new String[]{"missing", "missing/deeper", "afile", "afile/deeper", "noattrs", "group", "attrsIsDir"})
				assertIOError(path, () -> dialect.setDatasetAttributes(N5DirectoryPath.of(path), DATASET_ATTRIBUTES));
		assertFalse(Files.exists(root.resolve("missing")));
		assertEquals(3, Files.size(root.resolve("afile")));
		assertFalse(Files.exists(root.resolve("noattrs").resolve(ATTRIBUTES_JSON)));
		assertEquals(groupContent, readAttributesFile("group"));
	}

	/**
	 * Stored attributes that cannot be parsed as json (including an empty
	 * attributes file), or are json but not an object, or invalid dataset
	 * attributes, are a parse error, and are not overwritten.
	 */
	@Test
	public void testSetDatasetAttributesMalformed() throws IOException {

		final String[][] malformed = {
				{"malformed", "{ not json"},
				{"empty", ""},
				{"array", "[1,2]"},
				{"primitive", "42"},
				{"jsonnull", "null"},
				{"dimsNegative", "{\"dimensions\":[-10,20],\"blockSize\":[5,5],\"dataType\":\"uint8\",\"compression\":{\"type\":\"raw\"}}"}};
		for (final String[] c : malformed)
			writeAttributesFile(c[0], c[1]);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String[] c : malformed)
				assertThrows(c[0], N5JsonParseException.class, () -> dialect.setDatasetAttributes(N5DirectoryPath.of(c[0]), DATASET_ATTRIBUTES));
		for (final String[] c : malformed)
			assertEquals(c[0], c[1], readAttributesFile(c[0]));
	}

	/**
	 * Creating a group creates it and all missing parent groups. Creating an
	 * existing group, or a dataset (in N5 every dataset is also a group),
	 * changes nothing.
	 */
	@Test
	public void testCreateGroup() throws IOException {

		final String groupContent = "{\"a\":1}";
		writeAttributesFile("group", groupContent);
		final String datasetContent = "{\"dimensions\":[1],\"blockSize\":[1],\"dataType\":\"int64\",\"compression\":{\"type\":\"raw\"}}";
		writeAttributesFile("dataset", datasetContent);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final String path : new String[]{"", "/", "new", "a/b/c", "group", "dataset", "dataset/child"}) {
				dialect.createGroup(N5DirectoryPath.of(path));
				assertTrue(path, dialect.groupExists(N5DirectoryPath.of(path)));
			}
			assertTrue(dialect.groupExists(N5DirectoryPath.of("a")));
			assertTrue(dialect.groupExists(N5DirectoryPath.of("a/b")));
			assertTrue(dialect.datasetExists(N5DirectoryPath.of("dataset")));
		}
		assertEquals(groupContent, readAttributesFile("group"));
		assertEquals(datasetContent, readAttributesFile("dataset"));
		assertFalse(Files.exists(root.resolve("new").resolve(ATTRIBUTES_JSON)));
	}

	/**
	 * Creating a group at, or underneath, a regular file is an IO error.
	 */
	@Test
	public void testCreateGroupIOError() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String path : new String[]{"afile", "afile/deeper"})
				assertIOError(path, () -> dialect.createGroup(N5DirectoryPath.of(path)));
		assertEquals(3, Files.size(root.resolve("afile")));
	}

	/**
	 * In N5, creating a group does not read attributes, so a group with
	 * malformed attributes can be "created" (it already exists), and the
	 * attributes are not changed.
	 */
	@Test
	public void testCreateGroupMalformed() throws IOException {

		final String[][] malformed = {
				{"malformed", "{ not json"},
				{"empty", ""},
				{"array", "[1,2]"},
				{"dimsNegative", "{\"dimensions\":[-10,20],\"blockSize\":[5,5],\"dataType\":\"uint8\",\"compression\":{\"type\":\"raw\"}}"}};
		for (final String[] c : malformed)
			writeAttributesFile(c[0], c[1]);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String[] c : malformed) {
				dialect.createGroup(N5DirectoryPath.of(c[0]));
				dialect.createGroup(N5DirectoryPath.of(c[0] + "/child"));
				assertTrue(c[0], dialect.groupExists(N5DirectoryPath.of(c[0] + "/child")));
			}
		for (final String[] c : malformed)
			assertEquals(c[0], c[1], readAttributesFile(c[0]));
	}

	/**
	 * Creating a dataset creates it and all missing parent groups. An
	 * existing group (in N5 every dataset is also a group) becomes a dataset,
	 * and the dataset attributes of an existing dataset are replaced, also if
	 * they are invalid. Other attributes are not changed.
	 */
	@Test
	public void testCreateDataset() throws IOException {

		writeAttributesFile("group", "{\"a\":1}");
		writeAttributesFile("dataset", "{\"dimensions\":[1],\"blockSize\":[1],\"dataType\":\"int64\",\"compression\":{\"type\":\"raw\"},\"a\":1}");
		writeAttributesFile("dimsNegative", "{\"dimensions\":[-10,20],\"blockSize\":[5,5],\"dataType\":\"uint8\",\"compression\":{\"type\":\"raw\"},\"a\":1}");
		// NB: with caching, the old attributes may be cached
		dialect.getAttributes(N5DirectoryPath.of("group"));
		dialect.getAttributes(N5DirectoryPath.of("dataset"));
		dialect.getAttributes(N5DirectoryPath.of("dimsNegative"));
		final String[] paths = {"new", "a/b/c", "group", "dataset", "dimsNegative", "dataset/child"};
		for (final String path : paths)
			dialect.createDataset(N5DirectoryPath.of(path), DATASET_ATTRIBUTES);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final String path : paths)
				assertDatasetAttributes(path, N5DirectoryPath.of(path));
			for (final String path : new String[]{"group", "dataset", "dimsNegative"})
				assertEquals(path, (Integer)1, dialect.getAttribute(N5DirectoryPath.of(path), "a", Integer.class));
			for (final String path : new String[]{"a", "a/b"}) {
				assertTrue(path, dialect.groupExists(N5DirectoryPath.of(path)));
				assertFalse(path, dialect.datasetExists(N5DirectoryPath.of(path)));
			}
		}
	}

	/**
	 * Creating a dataset at, or underneath, a regular file is an IO error, and
	 * so are attributes that cannot be read. Nothing is created or changed.
	 */
	@Test
	public void testCreateDatasetIOError() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		Files.createDirectories(root.resolve("attrsIsDir").resolve(ATTRIBUTES_JSON));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String path : new String[]{"afile", "afile/deeper", "attrsIsDir"})
				assertIOError(path, () -> dialect.createDataset(N5DirectoryPath.of(path), DATASET_ATTRIBUTES));
		assertEquals(3, Files.size(root.resolve("afile")));
		assertTrue(Files.isDirectory(root.resolve("attrsIsDir").resolve(ATTRIBUTES_JSON)));
	}

	/**
	 * Stored attributes that cannot be parsed as json (including an empty
	 * attributes file), or are json but not an object, are a parse error, and
	 * are not overwritten.
	 */
	@Test
	public void testCreateDatasetMalformed() throws IOException {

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
				assertThrows(c[0], N5JsonParseException.class, () -> dialect.createDataset(N5DirectoryPath.of(c[0]), DATASET_ATTRIBUTES));
		for (final String[] c : malformed)
			assertEquals(c[0], c[1], readAttributesFile(c[0]));
	}

	/**
	 * Removing a group or dataset removes everything stored under it: nested
	 * groups and datasets, chunks, attributes (also malformed ones), and other
	 * files. Removing it again does nothing.
	 */
	@Test
	public void testRemove() throws IOException {

		writeAttributesFile("g", "{\"a\":1}");
		writeAttributesFile("g/d", "{\"dimensions\":[1],\"blockSize\":[1],\"dataType\":\"int64\",\"compression\":{\"type\":\"raw\"}}");
		Files.write(root.resolve("g/d/0"), new byte[]{1, 2, 3});
		writeAttributesFile("g/malformed", "{ not json");
		Files.write(root.resolve("g/other.txt"), new byte[]{1, 2, 3});
		writeAttributesFile("h", "{\"a\":1}");
		// NB: with caching, the hierarchy may be cached
		for (final String path : new String[]{"g", "g/d", "g/malformed", "h"})
			assertTrue(path, dialect.groupExists(N5DirectoryPath.of(path)));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			assertTrue(dialect.remove(N5DirectoryPath.of("g")));
			for (final String path : new String[]{"g", "g/d", "g/malformed"}) {
				assertFalse(path, dialect.groupExists(N5DirectoryPath.of(path)));
				assertFalse(path, dialect.datasetExists(N5DirectoryPath.of(path)));
				assertNull(path, dialect.getAttributes(N5DirectoryPath.of(path)));
			}
			assertFalse(Files.exists(root.resolve("g")));
			assertEquals("{\"a\":1}", readAttributesFile("h"));
			assertArrayEquals(new String[]{"h"}, dialect.list(N5DirectoryPath.of("")));
		}
	}

	/**
	 * Removing a path that is not a group or dataset (it does not exist, is a
	 * regular file, or is underneath one) does nothing.
	 */
	@Test
	public void testRemoveNonNode() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String path : new String[]{"missing", "missing/deeper", "afile", "afile/deeper"})
				assertTrue(path, dialect.remove(N5DirectoryPath.of(path)));
		assertEquals(3, Files.size(root.resolve("afile")));
	}

	/**
	 * Removing the root removes the container.
	 */
	@Test
	public void testRemoveRoot() throws IOException {

		writeAttributesFile("g", "{\"a\":1}");
		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		assertTrue(dialect.remove(N5DirectoryPath.of("")));
		assertFalse(Files.exists(root));
		assertFalse(dialect.groupExists(N5DirectoryPath.of("")));
		assertFalse(dialect.groupExists(N5DirectoryPath.of("g")));
	}
}
