package org.janelia.saalfeldlab.n5;

import static org.janelia.saalfeldlab.n5.N5Asserts.assertIOError;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;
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
 * Tests the parts of the {@link ContainerDialect} contract that do not depend
 * on the dialect, on the file system, with and without metadata caching.
 * <p>
 * Subclasses set up the container content for the tests: groups, datasets,
 * and stored metadata that is unreadable or malformed, in the dialect's own
 * format (see the abstract methods). What does depend on the dialect (e.g.,
 * which dataset attributes are valid, or whether a dataset is also a group)
 * is tested in the subclasses.
 * <p>
 * Every read is done twice, so that with caching the second read checks
 * what (if anything) the first read cached.
 */
@RunWith(Parameterized.class)
public abstract class AbstractContainerDialectTest {

	@Parameters(name = "cacheMeta={0}")
	public static Collection<Object[]> parameters() {

		return Arrays.asList(new Object[][]{{false}, {true}});
	}

	@Parameter
	public boolean cacheMeta;

	@Rule
	public final TemporaryFolder tmp = new TemporaryFolder();

	protected Path root;

	protected GsonN5Writer n5;

	protected ContainerDialect dialect;

	private GsonN5Writer uncached;

	@Before
	public void setUp() throws IOException {

		root = tmp.getRoot().toPath();
		n5 = createWriter(root, cacheMeta);
		dialect = n5.getContainerDialect();
	}

	@After
	public void tearDown() {

		n5.close();
		if (uncached != null)
			uncached.close();
	}

	// ┌───────────────────────────────────────────────────────────────────────┐
	// │ To be implemented by subclasses:                                      │
	// └───────────────────────────────────────────────────────────────────────┘

	/**
	 * Creates the writer under test, for the container at {@code root}.
	 */
	protected abstract GsonN5Writer createWriter(Path root, boolean cacheMeta);

	/**
	 * Writes a group at {@code path} (creating parent directories, but not
	 * parent groups).
	 *
	 * @param attributes
	 * 		the attributes of the group as a json object, or {@code null} for
	 * 		a group without attributes
	 */
	protected abstract void writeGroup(String path, String attributes) throws IOException;

	/**
	 * Writes a valid dataset at {@code path} with dimensions {@code [10, 20]}
	 * (in N5 order), creating parent directories, but not parent groups.
	 *
	 * @param attributes
	 * 		other attributes of the dataset as a json object, or {@code null}
	 * 		for none
	 */
	protected abstract void writeDataset(String path, String attributes) throws IOException;

	/**
	 * Writes a group at {@code path} whose attributes exist, but cannot be
	 * read (for example, because the attributes file is a directory).
	 */
	protected abstract void writeUnreadableAttributes(String path) throws IOException;

	/**
	 * Writes groups or datasets whose stored attributes are malformed: they
	 * cannot be parsed as json (including an empty file), or are json but not
	 * an object, or whatever else makes them malformed in this dialect.
	 * Reading, setting, or removing their attributes must throw
	 * {@link N5JsonParseException}.
	 *
	 * @param prefix
	 * 		prefix of the paths to write (e.g., {@code "malformed/"})
	 *
	 * @return the paths written
	 */
	protected abstract List<String> writeMalformedNodes(String prefix) throws IOException;

	/**
	 * Writes directories that are not a group or dataset in this dialect (for
	 * example, a directory without group or dataset metadata in Zarr). Their
	 * names must start with {@code "nonNode"}.
	 * <p>
	 * The default writes none (as in N5, where every directory is a group).
	 *
	 * @return the paths written
	 */
	protected List<String> writeNonNodeDirectories() throws IOException {

		return Collections.emptyList();
	}

	// ┌───────────────────────────────────────────────────────────────────────┐
	// │ Helpers:                                                              │
	// └───────────────────────────────────────────────────────────────────────┘

	/**
	 * Writes paths that are not a group or dataset: paths that do not exist,
	 * a regular file, paths underneath it, and the {@link
	 * #writeNonNodeDirectories() non-node directories} of the dialect.
	 *
	 * @return the paths written
	 */
	protected List<String> writeNonNodes() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		final List<String> paths = new ArrayList<>(Arrays.asList("missing", "missing/deeper", "afile", "afile/deeper"));
		paths.addAll(writeNonNodeDirectories());
		return paths;
	}

	/**
	 * A dialect on the test container without metadata caching, to check what
	 * has been written.
	 */
	protected ContainerDialect uncached() {

		if (uncached == null)
			uncached = createWriter(root, false);
		return uncached.getContainerDialect();
	}

	/**
	 * Everything stored under {@code root}: maps relative paths of files to
	 * their content, and of directories to {@code "<dir>"}. For checking that
	 * nothing has been written, by comparing snapshots.
	 */
	protected Map<String, String> snapshot() throws IOException {

		final Map<String, String> files = new TreeMap<>();
		if (!Files.exists(root))
			return files;
		try (final Stream<Path> paths = Files.walk(root)) {
			for (final Path p : (Iterable<Path>)paths::iterator)
				files.put(root.relativize(p).toString(),
						Files.isDirectory(p) ? "<dir>" : new String(Files.readAllBytes(p), StandardCharsets.ISO_8859_1));
		}
		return files;
	}

	protected static JsonObject json(final String json) {

		return JsonParser.parseString(json).getAsJsonObject();
	}

	// ┌───────────────────────────────────────────────────────────────────────┐
	// │ getAttribute:                                                         │
	// └───────────────────────────────────────────────────────────────────────┘

	/**
	 * A json null is a valid value of any type: {@code getAttribute} returns
	 * {@code JsonNull} for {@code JsonElement} and {@code JsonNull}, and
	 * {@code null} for any other type. This holds for an object member and
	 * an array element.
	 */
	@Test
	public void testGetAttributeJsonNull() throws IOException {

		writeGroup("group", "{\"a\":null,\"b\":[1,null]}");
		final Class<?>[] types = {Object.class, String.class, Integer.class, int.class, double[].class,
				List.class, Map.class, JsonObject.class, JsonElement.class, JsonNull.class};
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final String attributePath : new String[]{"a", "b[1]"}) {
				for (final Class<?> type : types) {
					final String msg = attributePath + " as " + type.getSimpleName();
					assertEquals(msg, type == JsonElement.class || type == JsonNull.class ? JsonNull.INSTANCE : null,
							dialect.getAttribute(N5DirectoryPath.of("group"), attributePath, type));
				}
			}
		}
	}

	/**
	 * An array with a json null element cannot be read as a primitive array:
	 * {@code N5ClassCastException}, both from {@code getAttribute} and from
	 * {@code removeAttribute} (which does not remove it).
	 */
	@Test
	public void testGetAttributeArrayWithNullAsPrimitiveArray() throws IOException {

		writeGroup("group", "{\"a\":[null,1]}");
		final N5DirectoryPath group = N5DirectoryPath.of("group");
		for (final Class<?> type : new Class<?>[]{int[].class, double[].class, boolean[].class}) {
			final String msg = "as " + type.getSimpleName();
			assertThrows(msg, N5ClassCastException.class, () -> dialect.getAttribute(group, "a", type));
			assertThrows(msg, N5ClassCastException.class, () -> dialect.removeAttribute(group, "a", type));
			assertEquals(msg, JsonParser.parseString("[null,1]"), dialect.getAttribute(group, "a", JsonArray.class));
		}
	}

	// ┌───────────────────────────────────────────────────────────────────────┐
	// │ getAttributes:                                                        │
	// └───────────────────────────────────────────────────────────────────────┘

	/**
	 * A group returns its attributes. A group without attributes, or with
	 * empty attributes, returns an empty object.
	 */
	@Test
	public void testGetAttributes() throws IOException {

		final String content = "{\"a\":1,\"b\":{\"c\":2}}";
		writeGroup("group", content);
		writeGroup("noattrs", null);
		writeGroup("emptyattrs", "{}");
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			assertEquals(json(content), dialect.getAttributes(N5DirectoryPath.of("group")));
			assertEquals(new JsonObject(), dialect.getAttributes(N5DirectoryPath.of("noattrs")));
			assertEquals(new JsonObject(), dialect.getAttributes(N5DirectoryPath.of("emptyattrs")));
		}
	}

	/**
	 * A path that is not a group or dataset has no attributes: {@code null}.
	 */
	@Test
	public void testGetAttributesOfNonNode() throws IOException {

		final List<String> paths = writeNonNodes();
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String path : paths)
				assertNull(path, dialect.getAttributes(N5DirectoryPath.of(path)));
	}

	/**
	 * Attributes that cannot be read are an IO error.
	 */
	@Test
	public void testGetAttributesUnreadable() throws IOException {

		writeUnreadableAttributes("unreadable");
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			assertIOError(() -> dialect.getAttributes(N5DirectoryPath.of("unreadable")));
	}

	/**
	 * Malformed attributes are a parse error.
	 */
	@Test
	public void testGetAttributesMalformed() throws IOException {

		final List<String> malformed = writeMalformedNodes("malformed/");
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String path : malformed)
				assertThrows(path, N5JsonParseException.class, () -> dialect.getAttributes(N5DirectoryPath.of(path)));
	}

	// ┌───────────────────────────────────────────────────────────────────────┐
	// │ listAttributes:                                                       │
	// └───────────────────────────────────────────────────────────────────────┘

	/**
	 * Lists the top-level attributes, with their inferred class.
	 */
	@Test
	public void testListAttributes() throws IOException {

		writeGroup("group", "{\"a\":1,\"b\":\"x\",\"c\":[1.5]}");
		final Map<String, Class<?>> expected = new HashMap<>();
		expected.put("a", long.class);
		expected.put("b", String.class);
		expected.put("c", double[].class);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			assertEquals(expected, dialect.listAttributes(N5DirectoryPath.of("group")));
	}

	/**
	 * A path that is not a group or dataset, or a group without attributes,
	 * has no attributes: an empty map.
	 */
	@Test
	public void testListAttributesOfNonNode() throws IOException {

		final List<String> paths = writeNonNodes();
		writeGroup("noattrs", null);
		paths.add("noattrs");
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String path : paths)
				assertEquals(path, Collections.emptyMap(), dialect.listAttributes(N5DirectoryPath.of(path)));
	}

	/**
	 * Attributes that cannot be read are an IO error.
	 */
	@Test
	public void testListAttributesUnreadable() throws IOException {

		writeUnreadableAttributes("unreadable");
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			assertIOError(() -> dialect.listAttributes(N5DirectoryPath.of("unreadable")));
	}

	/**
	 * Malformed attributes are a parse error.
	 */
	@Test
	public void testListAttributesMalformed() throws IOException {

		final List<String> malformed = writeMalformedNodes("malformed/");
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String path : malformed)
				assertThrows(path, N5JsonParseException.class, () -> dialect.listAttributes(N5DirectoryPath.of(path)));
	}

	// ┌───────────────────────────────────────────────────────────────────────┐
	// │ setAttributes:                                                        │
	// └───────────────────────────────────────────────────────────────────────┘

	/**
	 * New attributes (and their parent objects) are added, attributes whose
	 * paths are included are overridden, and all others remain unchanged. A
	 * dataset stays a dataset.
	 */
	@Test
	public void testSetAttributes() throws IOException {

		writeGroup("group", "{\"a\":1,\"b\":{\"c\":2},\"d\":3}");
		writeGroup("noattrs", null);
		writeDataset("dataset", "{\"a\":1}");
		// NB: with caching, the old attributes may be cached
		for (final String path : new String[]{"group", "noattrs", "dataset"})
			dialect.getAttributes(N5DirectoryPath.of(path));
		final Map<String, Object> attributes = new HashMap<>();
		attributes.put("b/e", 4);
		attributes.put("d", "x");
		attributes.put("f/g", true);
		dialect.setAttributes(N5DirectoryPath.of("group"), attributes);
		dialect.setAttributes(N5DirectoryPath.of("noattrs"), Collections.singletonMap("a", 1));
		dialect.setAttributes(N5DirectoryPath.of("dataset"), Collections.singletonMap("b", 2));
		final JsonObject expectedGroup = json("{\"a\":1,\"b\":{\"c\":2,\"e\":4},\"d\":\"x\",\"f\":{\"g\":true}}");
		final JsonObject expectedNoAttrs = json("{\"a\":1}");
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final ContainerDialect d : new ContainerDialect[]{dialect, uncached()}) {
				assertEquals(expectedGroup, d.getAttributes(N5DirectoryPath.of("group")));
				assertEquals(expectedNoAttrs, d.getAttributes(N5DirectoryPath.of("noattrs")));
				assertEquals((Integer)1, d.getAttribute(N5DirectoryPath.of("dataset"), "a", Integer.class));
				assertEquals((Integer)2, d.getAttribute(N5DirectoryPath.of("dataset"), "b", Integer.class));
				assertArrayEquals(new long[]{10, 20}, d.getDatasetAttributes(N5DirectoryPath.of("dataset")).getDimensions());
			}
		}
	}

	/**
	 * Attribute path "/" with a value that serializes to a json object
	 * (a JsonObject, a Map, or a plain Java object) replaces all attributes.
	 */
	@Test
	public void testSetAttributesReplaceAll() throws IOException {

		final JsonObject replacement = json("{\"b\":2}");
		final Object[] values = {replacement, Collections.singletonMap("b", 2), new B()};
		for (final Object value : values) {
			final String group = value.getClass().getSimpleName();
			writeGroup(group, "{\"a\":1}");
			// NB: with caching, the old attributes may be cached
			dialect.getAttributes(N5DirectoryPath.of(group));
			dialect.setAttributes(N5DirectoryPath.of(group), Collections.singletonMap("/", value));
			// NB: run twice: second iteration may use what the first iteration cached
			for (int i = 0; i < 2; i++) {
				assertEquals(group, replacement, dialect.getAttributes(N5DirectoryPath.of(group)));
				assertEquals(group, replacement, uncached().getAttributes(N5DirectoryPath.of(group)));
			}
		}
	}

	private static class B {

		final int b = 2;
	}

	/**
	 * A {@code null} or empty map changes nothing, and writes nothing.
	 */
	@Test
	public void testSetAttributesEmpty() throws IOException {

		writeGroup("group", "{\"a\":1}");
		writeGroup("noattrs", null);
		writeDataset("dataset", null);
		final Map<String, String> before = snapshot();
		for (final String path : new String[]{"group", "noattrs", "dataset"}) {
			dialect.setAttributes(N5DirectoryPath.of(path), null);
			dialect.setAttributes(N5DirectoryPath.of(path), Collections.emptyMap());
		}
		assertEquals(before, snapshot());
	}

	/**
	 * Setting attributes of a path that is not a group or dataset is an IO
	 * error (also for a {@code null} or empty map), and writes nothing.
	 */
	@Test
	public void testSetAttributesOfNonNode() throws IOException {

		final List<String> paths = writeNonNodes();
		final Map<String, String> before = snapshot();
		final List<Map<String, ?>> maps = Arrays.asList(Collections.singletonMap("a", 2), Collections.emptyMap(), null);
		for (final String path : paths)
			for (final Map<String, ?> map : maps)
				assertIOError(path, () -> dialect.setAttributes(N5DirectoryPath.of(path), map));
		assertEquals(before, snapshot());
	}

	/**
	 * Attributes that cannot be read are an IO error.
	 */
	@Test
	public void testSetAttributesUnreadable() throws IOException {

		writeUnreadableAttributes("unreadable");
		final Map<String, String> before = snapshot();
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			assertIOError(() -> dialect.setAttributes(N5DirectoryPath.of("unreadable"), Collections.singletonMap("a", 1)));
		assertEquals(before, snapshot());
	}

	/**
	 * Malformed attributes are a parse error, and nothing is written.
	 */
	@Test
	public void testSetAttributesMalformed() throws IOException {

		final List<String> malformed = writeMalformedNodes("malformed/");
		final Map<String, String> before = snapshot();
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String path : malformed)
				assertThrows(path, N5JsonParseException.class, () -> dialect.setAttributes(N5DirectoryPath.of(path), Collections.singletonMap("a", 1)));
		assertEquals(before, snapshot());
	}

	/**
	 * Setting attributes such that they would no longer be a json object
	 * throws {@code IllegalArgumentException}, and writes nothing.
	 */
	@Test
	public void testSetAttributesNonObjectRoot() throws IOException {

		writeGroup("group", "{\"a\":1}");
		final Map<String, String> before = snapshot();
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
			assertEquals(message, before, snapshot());
			assertEquals(message, json("{\"a\":1}"), dialect.getAttributes(N5DirectoryPath.of("group")));
		}
	}

	// ┌───────────────────────────────────────────────────────────────────────┐
	// │ removeAttribute:                                                      │
	// └───────────────────────────────────────────────────────────────────────┘

	/**
	 * Removes a top-level attribute, a nested attribute, an array element
	 * (later elements shift), an attribute whose name needs escaping, and an
	 * attribute addressed with "..". Removing a missing attribute returns
	 * {@code false}, and writes nothing.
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
			writeGroup(group, content);
			dialect.getAttributes(N5DirectoryPath.of(group)); // NB: with caching, the old attributes may be cached
			assertTrue(c[0], dialect.removeAttribute(N5DirectoryPath.of(group), c[0]));
			// NB: run twice: second iteration may use what the first iteration cached
			for (int i = 0; i < 2; i++) {
				assertEquals(c[0], json(c[1]), dialect.getAttributes(N5DirectoryPath.of(group)));
				assertEquals(c[0], json(c[1]), uncached().getAttributes(N5DirectoryPath.of(group)));
			}
		}
		writeGroup("missing", content);
		final Map<String, String> before = snapshot();
		for (final String attributePath : new String[]{"x", "a/x", "b/x", "e[3]", "e/x"}) {
			assertFalse(attributePath, dialect.removeAttribute(N5DirectoryPath.of("missing"), attributePath));
			assertNull(attributePath, dialect.removeAttribute(N5DirectoryPath.of("missing"), attributePath, Object.class));
		}
		assertEquals(before, snapshot());
	}

	/**
	 * Removing a typed attribute returns it. An attribute that cannot be read
	 * as the requested type throws {@code N5ClassCastException}, and is not
	 * removed.
	 */
	@Test
	public void testRemoveAttributeTyped() throws IOException {

		final String content = "{\"a\":1,\"b\":\"x\"}";
		writeGroup("group", content);
		final N5DirectoryPath group = N5DirectoryPath.of("group");
		dialect.getAttributes(group); // NB: with caching, the old attributes may be cached
		final Map<String, String> before = snapshot();
		assertThrows(N5ClassCastException.class, () -> dialect.removeAttribute(group, "b", Integer.class));
		assertThrows(N5ClassCastException.class, () -> dialect.removeAttribute(group, "a", int[].class));
		assertEquals(before, snapshot());
		assertEquals(json(content), dialect.getAttributes(group));
		assertEquals((Integer)1, dialect.removeAttribute(group, "a", Integer.class));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			assertEquals(json("{\"b\":\"x\"}"), dialect.getAttributes(group));
			assertEquals(json("{\"b\":\"x\"}"), uncached().getAttributes(group));
		}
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
			writeGroup(group, "{\"a\":null,\"b\":1}");
			dialect.getAttributes(N5DirectoryPath.of(group)); // NB: with caching, the old attributes may be cached
			if (type == null)
				assertTrue(dialect.removeAttribute(N5DirectoryPath.of(group), "a"));
			else
				assertEquals(group, type == JsonElement.class || type == JsonNull.class ? JsonNull.INSTANCE : null,
						dialect.removeAttribute(N5DirectoryPath.of(group), "a", type));
			// NB: run twice: second iteration may use what the first iteration cached
			for (int i = 0; i < 2; i++) {
				assertEquals(group, json("{\"b\":1}"), dialect.getAttributes(N5DirectoryPath.of(group)));
				assertEquals(group, json("{\"b\":1}"), uncached().getAttributes(N5DirectoryPath.of(group)));
			}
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
				writeGroup(group, content);
				dialect.getAttributes(N5DirectoryPath.of(group)); // NB: with caching, the old attributes may be cached
				if (typed) {
					final Map<?, ?> removed = dialect.removeAttribute(N5DirectoryPath.of(group), attributePath, Map.class);
					assertEquals(message, json(content), new Gson().toJsonTree(removed));
				} else
					assertTrue(message, dialect.removeAttribute(N5DirectoryPath.of(group), attributePath));
				// NB: run twice: second iteration may use what the first iteration cached
				for (int i = 0; i < 2; i++) {
					assertEquals(message, new JsonObject(), dialect.getAttributes(N5DirectoryPath.of(group)));
					assertEquals(message, new JsonObject(), uncached().getAttributes(N5DirectoryPath.of(group)));
					assertTrue(message, dialect.groupExists(N5DirectoryPath.of(group)));
				}
			}
		}
	}

	/**
	 * Removing from a path that is not a group or dataset, or has no (or
	 * empty) attributes, removes nothing, and writes nothing.
	 */
	@Test
	public void testRemoveAttributeOfNonNode() throws IOException {

		final List<String> paths = writeNonNodes();
		writeGroup("noattrs", null);
		writeGroup("emptyattrs", "{}");
		paths.add("noattrs");
		paths.add("emptyattrs");
		final Map<String, String> before = snapshot();
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final String path : paths) {
				for (final String attributePath : new String[]{"a", "/"}) {
					assertFalse(path, dialect.removeAttribute(N5DirectoryPath.of(path), attributePath));
					assertNull(path, dialect.removeAttribute(N5DirectoryPath.of(path), attributePath, Object.class));
				}
			}
		}
		assertEquals(before, snapshot());
	}

	/**
	 * Attributes that cannot be read are an IO error.
	 */
	@Test
	public void testRemoveAttributeUnreadable() throws IOException {

		writeUnreadableAttributes("unreadable");
		final Map<String, String> before = snapshot();
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final String attributePath : new String[]{"a", "/"}) {
				assertIOError(attributePath, () -> dialect.removeAttribute(N5DirectoryPath.of("unreadable"), attributePath));
				assertIOError(attributePath, () -> dialect.removeAttribute(N5DirectoryPath.of("unreadable"), attributePath, Object.class));
			}
		}
		assertEquals(before, snapshot());
	}

	/**
	 * Malformed attributes are a parse error, and nothing is written (also
	 * not when removing "/").
	 */
	@Test
	public void testRemoveAttributeMalformed() throws IOException {

		final List<String> malformed = writeMalformedNodes("malformed/");
		final Map<String, String> before = snapshot();
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final String path : malformed) {
				for (final String attributePath : new String[]{"a", "/"}) {
					final String message = path + " " + attributePath;
					assertThrows(message, N5JsonParseException.class, () -> dialect.removeAttribute(N5DirectoryPath.of(path), attributePath));
					assertThrows(message, N5JsonParseException.class, () -> dialect.removeAttribute(N5DirectoryPath.of(path), attributePath, Object.class));
				}
			}
		}
		assertEquals(before, snapshot());
	}

	// ┌───────────────────────────────────────────────────────────────────────┐
	// │ setDatasetAttributes:                                                 │
	// └───────────────────────────────────────────────────────────────────────┘

	/**
	 * Setting dataset attributes replaces the dataset attributes of an
	 * existing dataset. Other attributes are not changed.
	 */
	@Test
	public void testSetDatasetAttributes() throws IOException {

		writeDataset("dataset", "{\"a\":1}");
		final N5DirectoryPath path = N5DirectoryPath.of("dataset");
		// NB: with caching, the old attributes may be cached
		final DatasetAttributes attributes = dialect.getDatasetAttributes(path);
		dialect.setDatasetAttributes(path, attributes.withDimensions(new long[]{30, 40}));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final ContainerDialect d : new ContainerDialect[]{dialect, uncached()}) {
				final DatasetAttributes actual = d.getDatasetAttributes(path);
				assertArrayEquals(new long[]{30, 40}, actual.getDimensions());
				assertArrayEquals(attributes.getBlockSize(), actual.getBlockSize());
				assertEquals(attributes.getDataType(), actual.getDataType());
				assertEquals((Integer)1, d.getAttribute(path, "a", Integer.class));
			}
		}
	}

	/**
	 * Setting dataset attributes of a path that is not a dataset (it is not a
	 * group or dataset, or a group) is an IO error, and so are attributes
	 * that cannot be read. Nothing is written.
	 */
	@Test
	public void testSetDatasetAttributesIOError() throws IOException {

		writeDataset("dataset", null);
		final DatasetAttributes attributes = dialect.getDatasetAttributes(N5DirectoryPath.of("dataset"));
		final List<String> paths = writeNonNodes();
		writeGroup("noattrs", null);
		writeGroup("group", "{\"a\":1}");
		writeUnreadableAttributes("unreadable");
		paths.addAll(Arrays.asList("noattrs", "group", "unreadable"));
		final Map<String, String> before = snapshot();
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String path : paths)
				assertIOError(path, () -> dialect.setDatasetAttributes(N5DirectoryPath.of(path), attributes));
		assertEquals(before, snapshot());
	}

	// ┌───────────────────────────────────────────────────────────────────────┐
	// │ createGroup:                                                          │
	// └───────────────────────────────────────────────────────────────────────┘

	/**
	 * Creating a group creates it and all missing parent groups. Creating an
	 * existing group does not change it.
	 */
	@Test
	public void testCreateGroup() throws IOException {

		writeGroup("group", "{\"a\":1}");
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final String path : new String[]{"", "/", "new", "a/b/c", "group"}) {
				dialect.createGroup(N5DirectoryPath.of(path));
				assertTrue(path, dialect.groupExists(N5DirectoryPath.of(path)));
			}
			for (final String path : new String[]{"a", "a/b"})
				assertTrue(path, dialect.groupExists(N5DirectoryPath.of(path)));
		}
		for (final ContainerDialect d : new ContainerDialect[]{dialect, uncached()}) {
			for (final String path : new String[]{"new", "a", "a/b", "a/b/c", "group"})
				assertTrue(path, d.groupExists(N5DirectoryPath.of(path)));
			assertEquals(json("{\"a\":1}"), d.getAttributes(N5DirectoryPath.of("group")));
			assertEquals(new JsonObject(), d.getAttributes(N5DirectoryPath.of("new")));
		}
	}

	/**
	 * Creating a group at, or underneath, a regular file is an IO error, and
	 * writes nothing.
	 */
	@Test
	public void testCreateGroupIOError() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		final Map<String, String> before = snapshot();
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String path : new String[]{"afile", "afile/deeper"})
				assertIOError(path, () -> dialect.createGroup(N5DirectoryPath.of(path)));
		assertEquals(before, snapshot());
	}

	// ┌───────────────────────────────────────────────────────────────────────┐
	// │ createDataset:                                                        │
	// └───────────────────────────────────────────────────────────────────────┘

	/**
	 * Creating a dataset creates it and all missing parent groups. The dataset
	 * attributes of an existing dataset are replaced, and its other attributes
	 * are not changed.
	 */
	@Test
	public void testCreateDataset() throws IOException {

		writeDataset("dataset", "{\"a\":1}");
		// NB: with caching, the old attributes may be cached
		dialect.getAttributes(N5DirectoryPath.of("dataset"));
		dialect.getDatasetAttributes(N5DirectoryPath.of("dataset"));
		final DatasetAttributes attributes = n5.getConvertedDatasetAttributes(
				new DatasetAttributes(new long[]{30, 40}, new int[]{3, 4}, DataType.INT16));
		final String[] paths = {"new", "a/b/c", "dataset"};
		for (final String path : paths)
			dialect.createDataset(N5DirectoryPath.of(path), attributes);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final ContainerDialect d : new ContainerDialect[]{dialect, uncached()}) {
				for (final String path : paths) {
					final DatasetAttributes created = d.getDatasetAttributes(N5DirectoryPath.of(path));
					assertArrayEquals(path, new long[]{30, 40}, created.getDimensions());
					assertArrayEquals(path, new int[]{3, 4}, created.getBlockSize());
					assertEquals(path, DataType.INT16, created.getDataType());
				}
				assertEquals((Integer)1, d.getAttribute(N5DirectoryPath.of("dataset"), "a", Integer.class));
				for (final String path : new String[]{"a", "a/b"}) {
					assertTrue(path, d.groupExists(N5DirectoryPath.of(path)));
					assertFalse(path, d.datasetExists(N5DirectoryPath.of(path)));
				}
			}
		}
	}

	/**
	 * Creating a dataset at, or underneath, a regular file is an IO error, and
	 * writes nothing.
	 */
	@Test
	public void testCreateDatasetIOError() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		final DatasetAttributes attributes = n5.getConvertedDatasetAttributes(
				new DatasetAttributes(new long[]{30, 40}, new int[]{3, 4}, DataType.INT16));
		final Map<String, String> before = snapshot();
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String path : new String[]{"afile", "afile/deeper"})
				assertIOError(path, () -> dialect.createDataset(N5DirectoryPath.of(path), attributes));
		assertEquals(before, snapshot());
	}

	// ┌───────────────────────────────────────────────────────────────────────┐
	// │ remove:                                                               │
	// └───────────────────────────────────────────────────────────────────────┘

	/**
	 * Removing a group removes everything stored under it: nested groups and
	 * datasets, chunks, attributes (also malformed ones), and other files.
	 * Removing it again does nothing.
	 */
	@Test
	public void testRemove() throws IOException {

		writeGroup("g", "{\"a\":1}");
		writeDataset("g/d", null);
		Files.write(root.resolve("g/d/0"), new byte[]{1, 2, 3});
		final List<String> malformed = writeMalformedNodes("g/malformed/");
		Files.write(root.resolve("g/other.txt"), new byte[]{1, 2, 3});
		writeGroup("h", "{\"a\":1}");
		// NB: with caching, the hierarchy may be cached
		assertTrue(dialect.groupExists(N5DirectoryPath.of("g")));
		assertTrue(dialect.datasetExists(N5DirectoryPath.of("g/d")));
		assertTrue(dialect.groupExists(N5DirectoryPath.of("h")));
		final List<String> removed = new ArrayList<>(Arrays.asList("g", "g/d"));
		removed.addAll(malformed);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			assertTrue(dialect.remove(N5DirectoryPath.of("g")));
			for (final String path : removed) {
				assertFalse(path, dialect.groupExists(N5DirectoryPath.of(path)));
				assertFalse(path, dialect.datasetExists(N5DirectoryPath.of(path)));
				assertNull(path, dialect.getAttributes(N5DirectoryPath.of(path)));
			}
			assertFalse(Files.exists(root.resolve("g")));
			assertEquals(json("{\"a\":1}"), dialect.getAttributes(N5DirectoryPath.of("h")));
			assertArrayEquals(new String[]{"h"}, dialect.list(N5DirectoryPath.of("")));
		}
	}

	/**
	 * Removing a directory that is not a group or dataset removes it too, with
	 * everything underneath it.
	 */
	@Test
	public void testRemoveDirectory() throws IOException {

		Files.createDirectories(root.resolve("dir"));
		writeGroup("dir/g", null);
		Files.write(root.resolve("dir/other.txt"), new byte[]{1, 2, 3});
		final List<String> paths = new ArrayList<>(writeNonNodeDirectories());
		paths.add("dir");
		// NB: with caching, the hierarchy may be cached
		assertTrue(dialect.groupExists(N5DirectoryPath.of("dir/g")));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final String path : paths) {
				assertTrue(path, dialect.remove(N5DirectoryPath.of(path)));
				assertFalse(path, Files.exists(root.resolve(path)));
			}
			assertFalse(dialect.groupExists(N5DirectoryPath.of("dir/g")));
		}
	}

	/**
	 * Removing a path that is not directory-like (it does not exist, is a
	 * regular file, or is underneath one) does nothing.
	 */
	@Test
	public void testRemoveNonDirectory() throws IOException {

		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		final Map<String, String> before = snapshot();
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String path : new String[]{"missing", "missing/deeper", "afile", "afile/deeper"})
				assertTrue(path, dialect.remove(N5DirectoryPath.of(path)));
		assertEquals(before, snapshot());
	}

	/**
	 * Removing the root removes the container.
	 */
	@Test
	public void testRemoveRoot() throws IOException {

		writeGroup("g", "{\"a\":1}");
		Files.write(root.resolve("afile"), new byte[]{1, 2, 3});
		// NB: with caching, the hierarchy may be cached
		assertTrue(dialect.groupExists(N5DirectoryPath.of("g")));
		assertTrue(dialect.remove(N5DirectoryPath.of("")));
		assertFalse(Files.exists(root));
		assertFalse(dialect.groupExists(N5DirectoryPath.of("")));
		assertFalse(dialect.groupExists(N5DirectoryPath.of("g")));
	}
}
