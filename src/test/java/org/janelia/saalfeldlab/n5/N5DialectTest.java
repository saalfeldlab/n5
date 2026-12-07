package org.janelia.saalfeldlab.n5;

import static org.janelia.saalfeldlab.n5.N5Asserts.assertIOError;
import static org.janelia.saalfeldlab.n5.N5KeyValueReader.ATTRIBUTES_JSON;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.gson.JsonObject;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.janelia.saalfeldlab.n5.N5Exception.N5JsonParseException;
import org.janelia.saalfeldlab.n5.N5Path.N5DirectoryPath;
import org.junit.Test;

/**
 * Tests the {@link ContainerDialect} contract for {@link N5Dialect} on the
 * file system, with and without metadata caching.
 * <p>
 * Every read is done twice, so that with caching the second read checks
 * what (if anything) the first read cached.
 */
public class N5DialectTest extends AbstractContainerDialectTest {

	@Override
	protected GsonN5Writer createWriter(final Path root, final boolean cacheMeta) {

		return new N5FSWriter(root.toString(), cacheMeta);
	}

	@Override
	protected void writeGroup(final String path, final String attributes) throws IOException {

		Files.createDirectories(root.resolve(path));
		if (attributes != null)
			writeAttributesFile(path, attributes);
	}

	@Override
	protected void writeDataset(final String path, final String attributes) throws IOException {

		final JsonObject json = json(dataset("\"compression\":{\"type\":\"raw\"}"));
		if (attributes != null)
			json(attributes).entrySet().forEach(e -> json.add(e.getKey(), e.getValue()));
		writeAttributesFile(path, json.toString());
	}

	@Override
	protected void writeUnreadableAttributes(final String path) throws IOException {

		Files.createDirectories(root.resolve(path).resolve(ATTRIBUTES_JSON));
	}

	/**
	 * Attributes that cannot be parsed as json (including an empty attributes
	 * file), or are json but not an object.
	 */
	@Override
	protected List<String> writeMalformedNodes(final String prefix) throws IOException {

		final List<String> paths = new ArrayList<>();
		for (final String[] c : MALFORMED_JSON) {
			writeAttributesFile(prefix + c[0], c[1]);
			paths.add(prefix + c[0]);
		}
		return paths;
	}

	private static final String[][] MALFORMED_JSON = {
			{"malformed", "{ not json"},
			{"empty", ""},
			{"array", "[1,2]"},
			{"primitive", "42"},
			{"jsonnull", "null"}};

	private void writeAttributesFile(final String group, final String content) throws IOException {

		Files.createDirectories(root.resolve(group));
		Files.write(root.resolve(group).resolve(ATTRIBUTES_JSON), content.getBytes(StandardCharsets.UTF_8));
	}

	private String readAttributesFile(final String group) throws IOException {

		return new String(Files.readAllBytes(root.resolve(group).resolve(ATTRIBUTES_JSON)), StandardCharsets.UTF_8);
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
	 * In N5 every dataset is also a group, so creating a group at, or
	 * underneath, a dataset changes nothing.
	 */
	@Test
	public void testCreateGroupOfDataset() throws IOException {

		final String datasetContent = "{\"dimensions\":[1],\"blockSize\":[1],\"dataType\":\"int64\",\"compression\":{\"type\":\"raw\"}}";
		writeAttributesFile("dataset", datasetContent);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final String path : new String[]{"dataset", "dataset/child"}) {
				dialect.createGroup(N5DirectoryPath.of(path));
				assertTrue(path, dialect.groupExists(N5DirectoryPath.of(path)));
			}
			assertTrue(dialect.datasetExists(N5DirectoryPath.of("dataset")));
		}
		assertEquals(datasetContent, readAttributesFile("dataset"));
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
	 * In N5 every dataset is also a group, so an existing group becomes a
	 * dataset, and a dataset can contain a dataset. Existing dataset
	 * attributes are replaced, also if they are invalid. Other attributes are
	 * not changed.
	 */
	@Test
	public void testCreateDatasetOfGroup() throws IOException {

		writeAttributesFile("group", "{\"a\":1}");
		writeAttributesFile("dataset", "{\"dimensions\":[1],\"blockSize\":[1],\"dataType\":\"int64\",\"compression\":{\"type\":\"raw\"},\"a\":1}");
		writeAttributesFile("dimsNegative", "{\"dimensions\":[-10,20],\"blockSize\":[5,5],\"dataType\":\"uint8\",\"compression\":{\"type\":\"raw\"},\"a\":1}");
		// NB: with caching, the old attributes may be cached
		dialect.getAttributes(N5DirectoryPath.of("group"));
		dialect.getAttributes(N5DirectoryPath.of("dataset"));
		dialect.getAttributes(N5DirectoryPath.of("dimsNegative"));
		final String[] paths = {"group", "dimsNegative", "dataset/child"};
		for (final String path : paths)
			dialect.createDataset(N5DirectoryPath.of(path), DATASET_ATTRIBUTES);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++) {
			for (final String path : paths)
				assertDatasetAttributes(path, N5DirectoryPath.of(path));
			for (final String path : new String[]{"group", "dimsNegative"})
				assertEquals(path, (Integer)1, dialect.getAttribute(N5DirectoryPath.of(path), "a", Integer.class));
		}
	}

	/**
	 * Creating a dataset where the attributes cannot be read is an IO error.
	 */
	@Test
	public void testCreateDatasetUnreadable() throws IOException {

		Files.createDirectories(root.resolve("attrsIsDir").resolve(ATTRIBUTES_JSON));
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			assertIOError(() -> dialect.createDataset(N5DirectoryPath.of("attrsIsDir"), DATASET_ATTRIBUTES));
		assertTrue(Files.isDirectory(root.resolve("attrsIsDir").resolve(ATTRIBUTES_JSON)));
	}

	/**
	 * Stored attributes that cannot be parsed as json (including an empty
	 * attributes file), or are json but not an object, are a parse error, and
	 * are not overwritten.
	 */
	@Test
	public void testCreateDatasetMalformed() throws IOException {

		for (final String[] c : MALFORMED_JSON)
			writeAttributesFile(c[0], c[1]);
		// NB: run twice: second iteration may use what the first iteration cached
		for (int i = 0; i < 2; i++)
			for (final String[] c : MALFORMED_JSON)
				assertThrows(c[0], N5JsonParseException.class, () -> dialect.createDataset(N5DirectoryPath.of(c[0]), DATASET_ATTRIBUTES));
		for (final String[] c : MALFORMED_JSON)
			assertEquals(c[0], c[1], readAttributesFile(c[0]));
	}
}
