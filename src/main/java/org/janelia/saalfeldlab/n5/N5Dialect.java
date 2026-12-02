package org.janelia.saalfeldlab.n5;

import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonIOException;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonSyntaxException;
import java.lang.reflect.Type;
import java.util.Collections;
import java.util.Map;
import org.janelia.saalfeldlab.n5.N5Exception.N5ClassCastException;
import org.janelia.saalfeldlab.n5.N5Exception.N5IOException;
import org.janelia.saalfeldlab.n5.N5Exception.N5JsonParseException;
import org.janelia.saalfeldlab.n5.N5Exception.N5NoSuchKeyException;
import org.janelia.saalfeldlab.n5.N5Path.N5DirectoryPath;

import static org.janelia.saalfeldlab.n5.N5KeyValueReader.ATTRIBUTES_JSON;

/**
 * {@code ContainerDialect} for the N5 format.
 * <ul>
 * <li>Every directory is a group.</li>
 * <li>All attributes of a group/dataset are stored in "attributes.json".</li>
 * <li>Every group that has the mandatory dataset attributes is a dataset.</li>
 * </ul>
 */
public final class N5Dialect implements ContainerDialect {

	private final HierarchyStore store;
	private final Gson gson;

	public N5Dialect(
			final HierarchyStore store,
			final Gson gson) {
		this.store = store;
		this.gson = gson;
	}

	@Override
	public HierarchyStore getHierarchyStore() {
		return store;
	}

	@Override
	public Gson getGson() {
		return gson;
	}

	@Override
	public ContainerDialect withStore(final HierarchyStore store) {
		return new N5Dialect(store, gson);
	}

	@Override
	public ContainerDialect withGson(final Gson gson) {
		return new N5Dialect(store, gson);
	}

	/**
	 * Reads the attributes stored in {@code path/attributes.json}.
	 *
	 * @return the stored attributes, or {@code null} if there is no
	 * 		<em>attributes.json</em> (even if {@code path} is a group)
	 *
	 * @throws N5IOException
	 * 		if the attributes cannot be read
	 * @throws N5JsonParseException
	 * 		if the stored attributes are empty, or cannot be parsed as json,
	 * 		or are json but not an object
	 */
	private JsonObject readStoredAttributes(
			final N5DirectoryPath path) throws N5IOException, N5JsonParseException {

		return GsonUtils.asJsonObject(
				store.readAttributesJson(path, ATTRIBUTES_JSON, gson),
				() -> path.resolve(ATTRIBUTES_JSON).normalPath());
	}

	@Override
	public <T> T getAttribute(
			final N5DirectoryPath path,
			final String attributePath,
			final Type type) throws N5IOException, N5JsonParseException, N5ClassCastException {

		final JsonObject attributes = readStoredAttributes(path);
		final String normalizedAttributePath = N5URI.normalizeAttributePath(attributePath);
		try {
			return GsonUtils.readAttribute(attributes, normalizedAttributePath, type, gson);
		} catch (JsonIOException | JsonSyntaxException | NumberFormatException | ClassCastException e) {
			throw new N5ClassCastException(e);
		}
	}

	@Override
	public DatasetAttributes getDatasetAttributes(
			final N5DirectoryPath path) throws N5IOException, N5JsonParseException {

		final JsonObject attributes = readStoredAttributes(path);
		try {
			// NB: Returns null if the mandatory dataset attributes are not
			// present (not a dataset), and throws if they are present but
			// invalid.
			return gson.fromJson(attributes, DatasetAttributes.class);
		} catch (final N5Exception e) {
			throw e;
		} catch (final RuntimeException e) {
			// NB: Invalid values surface as JsonParseException from Gson and
			// the adapters, but also as arbitrary RuntimeExceptions from
			// deserializers and the DatasetAttributes constructor.
			throw new N5JsonParseException("Invalid dataset attributes in " + path.resolve(ATTRIBUTES_JSON).normalPath(), e);
		}
	}

	@Override
	public boolean datasetExists(
			final N5DirectoryPath path) throws N5IOException, N5JsonParseException {

		return getDatasetAttributes(path) != null;
	}

	@Override
	public boolean groupExists(
			final N5DirectoryPath path) throws N5IOException {

		return store.isDirectory(path);
	}

	@Override
	public String[] list(
			final N5DirectoryPath path) throws N5IOException, N5NoSuchKeyException {

		return store.listDirectories(path);
	}

	@Override
	public JsonObject getAttributes(
			final N5DirectoryPath path) throws N5IOException, N5JsonParseException {

		final JsonObject json = readStoredAttributes(path);
		if (json == null)
			return store.isDirectory(path) ? new JsonObject() : null;
		return json;
	}

	@Override
	public <T> void setAttribute(
			final N5DirectoryPath path,
			final String attributePath,
			final T attribute) throws N5IOException, N5JsonParseException {

		setAttributes(path, Collections.singletonMap(attributePath, attribute));
	}

	@Override
	public void setAttributes(
			final N5DirectoryPath path,
			final Map<String, ?> attributes) throws N5IOException, N5JsonParseException {

		if (!store.isDirectory(path))
			throw new N5IOException(String.format("Directory does not exist: %s", path));

		if (attributes == null || attributes.isEmpty())
			return;

		final JsonElement root = GsonUtils.insertAttributes(getAttributes(path), attributes, gson);
		if (!root.isJsonObject())
			throw new IllegalArgumentException(
					"Attributes must be a JSON object, but setting " + attributes.keySet() + " would replace them with a non-object");
		store.writeAttributesJson(path, ATTRIBUTES_JSON, root, gson);
	}

	private static boolean isRoot(final String normalizedAttributePath) {

		return normalizedAttributePath.isEmpty() || normalizedAttributePath.equals("/");
	}

	@Override
	public boolean removeAttribute(
			final N5DirectoryPath path,
			final String attributePath) throws N5IOException, N5JsonParseException {

		final JsonObject root = readStoredAttributes(path);
		if (root == null || root.isEmpty())
			return false;

		final String normalizedAttributePath = N5URI.normalizeAttributePath(attributePath);

		if (isRoot(normalizedAttributePath)) {
			store.writeAttributesJson(path, ATTRIBUTES_JSON, new JsonObject(), gson);
			return true;
		}

		if (null != GsonUtils.removeAttribute(root, normalizedAttributePath)) {
			store.writeAttributesJson(path, ATTRIBUTES_JSON, root, gson);
			return true;
		}

		return false;
	}

	@Override
	public <T> T removeAttribute(
			final N5DirectoryPath path,
			final String attributePath,
			final Class<T> clazz) throws N5IOException, N5JsonParseException, N5ClassCastException {

		final JsonObject root = readStoredAttributes(path);
		if (root == null || root.isEmpty())
			return null;

		final String normalizedAttributePath = N5URI.normalizeAttributePath(attributePath);

		final JsonElement element = GsonUtils.getAttribute(root, normalizedAttributePath);
		if (element == null)
			return null;

		final T obj;
		if (element.isJsonNull()) {
			// NB: A json null is a valid value of any T. Remove it, and return
			// it as JsonNull if T is JsonElement or JsonNull, otherwise null.
			obj = (clazz == JsonElement.class || clazz == JsonNull.class) ? clazz.cast(JsonNull.INSTANCE) : null;
		} else {
			try {
				obj = GsonUtils.parseAttributeElement(element, gson, clazz);
			} catch (JsonIOException | JsonSyntaxException | NumberFormatException | ClassCastException e) {
				throw new N5ClassCastException(e);
			}
		}

		if (isRoot(normalizedAttributePath)) {
			store.writeAttributesJson(path, ATTRIBUTES_JSON, new JsonObject(), gson);
		} else {
			GsonUtils.removeAttribute(root, normalizedAttributePath);
			store.writeAttributesJson(path, ATTRIBUTES_JSON, root, gson);
		}
		return obj;
	}

	@Override
	public void setDatasetAttributes(
			final N5DirectoryPath path,
			final DatasetAttributes attributes) throws N5IOException, N5JsonParseException {

		if (!datasetExists(path))
			throw new N5IOException("Not a dataset: " + path);
		setAttributes(path, attributes.asMap());
	}

	@Override
	public void createGroup(
			final N5DirectoryPath path) throws N5IOException {

		store.createDirectories(path);
	}

	@Override
	public void createDataset(
			final N5DirectoryPath path,
			final DatasetAttributes attributes) throws N5IOException, N5JsonParseException {

		if (!store.isDirectory(path))
			store.createDirectories(path);
		setAttributes(path, attributes.asMap());
	}

	@Override
	public boolean remove(
			final N5DirectoryPath path) throws N5IOException {

		if (store.isDirectory(path))
			store.removeDirectory(path);

		// an IOException should have occurred if anything had failed midway
		return true;
	}
}
