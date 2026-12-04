package org.janelia.saalfeldlab.n5;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import java.lang.reflect.Type;
import java.util.Map;
import org.janelia.saalfeldlab.n5.N5Exception.N5ClassCastException;
import org.janelia.saalfeldlab.n5.N5Exception.N5IOException;
import org.janelia.saalfeldlab.n5.N5Exception.N5JsonParseException;
import org.janelia.saalfeldlab.n5.N5Exception.N5NoSuchKeyException;
import org.janelia.saalfeldlab.n5.N5Path.N5DirectoryPath;


/**
 * Methods to read/write groups, datasets, and attributes of a container. This
 * abstracts how attributes are stored, what constitutes a group or a dataset,
 * etc, because these details vary between N5, Zarr v2, and Zarr v3.
 * <p>
 * {@code ContainerDialect} is used by {@link GsonKeyValueN5Reader} and {@link
 * GsonKeyValueN5Writer} for hierarchy and metadata management (basically
 * everything that does not concern {@code DataBlock}s).
 */
// TODO Should this be generically typed on the DatasetAttributes sub-class?
public interface ContainerDialect {

	/**
	 * Get the {@link HierarchyStore} of this {@code ContainerDialect}.
	 * <p>
	 * This is used to implement low-level hierarchy and metadata IO: creating,
	 * deleting, and listing directories, as well as reading and writing
	 * json files.
	 *
	 * @return the {@code HierarchyStore}
	 */
	HierarchyStore getHierarchyStore();

	/**
	 * Get the {@link Gson} instance of this {@code ContainerDialect}.
	 * <p>
	 * This is used for de/serializing attributes and has the all required
	 * adapters for compressions, codecs, etc.
	 *
	 * @return the {@code Gson}
	 */
	Gson getGson();

	/**
	 * Create a copy of this {@code ContainerDialect} that reads and writes
	 * through the given {@link HierarchyStore}, instead of {@link
	 * #getHierarchyStore() the current one}. The copy keeps everything else:
	 * the {@link #getGson() Gson}, and all dialect-specific configuration.
	 *
	 * @param store
	 * 		the new {@code HierarchyStore}
	 *
	 * @return a copy of this {@code ContainerDialect} on {@code store}
	 */
	ContainerDialect withStore(HierarchyStore store);

	/**
	 * Create a copy of this {@code ContainerDialect} that de/serializes
	 * attributes with the given {@link Gson}, instead of {@link #getGson() the
	 * current one}. The copy keeps everything else: the {@link
	 * #getHierarchyStore() HierarchyStore}, and all dialect-specific
	 * configuration.
	 * <p>
	 * This is for <em>adding</em> type adapters, for example those of a
	 * metadata convention. The dialect itself relies on adapters registered in
	 * {@link #getGson()} (for dataset attributes, compressions, codecs, etc.),
	 * so {@code gson} must be derived from this dialect's {@code Gson}, e.g.
	 * <pre>{@code
	 * dialect.withGson(dialect.getGson().newBuilder()
	 *         .registerTypeAdapter(MyType.class, new MyTypeAdapter())
	 *         .create());
	 * }</pre>
	 * <em>A {@code Gson} built from scratch silently drops the dialect adapters, and the
	 * dialect fails to read its own metadata!</em>
	 *
	 * @param gson
	 * 		the new {@code Gson}, derived from {@link #getGson()}
	 *
	 * @return a copy of this {@code ContainerDialect} using {@code gson}
	 */
	ContainerDialect withGson(Gson gson);

	// ┌───────────────────────────────────────────────────────────────────────┐
	// │ READ:                                                                 │
	// └───────────────────────────────────────────────────────────────────────┘

	/**
	 * Read an attribute of a group or dataset.
	 * <p>
	 * Note, that whole attribute subtrees may be retrieved (as
	 * {@code JsonObject.class}, or {@code Map.class}). For example,
	 * {@code attributePath="/"} refers to the whole attribute tree.
	 * <p>
	 * Attribute paths address the attributes as returned by
	 * {@link #getAttributes}, except that a dialect may map some attribute
	 * paths to other values (e.g., Zarr v2 can map the N5 dataset attribute
	 * keys, like "dimensions", to the corresponding .zarray values). {@link
	 * #setAttribute} maps the same attribute paths.
	 *
	 * @param path
	 * 		group or dataset path
	 * @param attributePath
	 * 		attribute path
	 * @param type
	 * 		attribute Type (use this for specifying generic types)
	 * @param <T>
	 * 		the attribute type
	 *
	 * @return the attribute or {@code null} if the path or attribute does not exist
	 *
	 * @throws N5IOException
	 * 		if an IO error occurs while reading the attributes file
	 * @throws N5JsonParseException
	 * 		if the stored attributes are empty, or cannot be parsed as json,
	 * 		or are json but not an object (an array, a primitive, or {@code null}).
	 * @throws N5ClassCastException
	 * 		if the attribute exists but is not of the specified {@code type}
	 */
	<T> T getAttribute(
			N5DirectoryPath path,
			String attributePath,
			Type type) throws N5IOException, N5JsonParseException, N5ClassCastException;

	/**
	 * Reads the dataset attributes (dimensions, block size, data type, etc.)
	 * of the dataset at {@code path}, and returns them as {@code DatasetAttributes}.
	 * <p>
	 * Which attributes are mandatory, and where they are stored, is defined by
	 * the dialect. (For example, N5 stores them in <em>attributes.json</em>,
	 * next to other attributes, and Zarr v2 in <em>.zarray</em>.)
	 * <p>
	 * Returns {@code null} if {@code path} is not a dataset of this dialect,
	 * that is, if the mandatory dataset attributes are not present (e.g., the
	 * path does not exist, is a regular file, or is a group).
	 * <p>
	 * If the dataset attributes are present, but invalid (e.g., of
	 * the wrong json type, with an unknown data type or codec, or with
	 * inconsistent dimensions and block size), throws {@code N5JsonParseException}
	 * instead of returning {@code null}: A corrupt dataset is not reported as a
	 * missing one.
	 *
	 * @param path
	 * 		dataset path
	 *
	 * @return the dataset attributes, or {@code null} if {@code path} is not a
	 * 		dataset
	 *
	 * @throws N5IOException
	 * 		if the attributes cannot be read
	 * @throws N5JsonParseException
	 * 		if the stored attributes are empty, or cannot be parsed as json,
	 * 		or are json but not an object (an array, a primitive, or
	 * 		{@code null}), or if the mandatory dataset attributes are present
	 * 		but invalid.
	 */
	DatasetAttributes getDatasetAttributes(N5DirectoryPath path) throws N5IOException, N5JsonParseException;

	/**
	 * Test whether a dataset exists at a given {@code path}.
	 * <p>
	 * Returns {@code false} if {@code path} does not exist, is a regular file
	 * (or underneath one), or doesn't have the mandatory dataset attributes.
	 * Whether a dataset is also a group (see {@link #groupExists}) is defined
	 * by the dialect.
	 * <p>
	 * A corrupt dataset is not reported as a missing one: if the mandatory
	 * dataset attributes are present but invalid, this throws
	 * {@code N5JsonParseException} rather than returning {@code false}.
	 * <p>
	 * The default implementation tests whether {@link #getDatasetAttributes}
	 * returns non-{@code null}. Dialects may override it with a cheaper check
	 * that gives the same result.
	 *
	 * @param path
	 * 		path to check
	 *
	 * @return {@code true} if {@code path} is a dataset
	 *
	 * @throws N5IOException
	 * 		if the attributes cannot be read
	 * @throws N5JsonParseException
	 * 		if the stored attributes are empty, or cannot be parsed as json,
	 * 		or are json but not an object (an array, a primitive, or
	 * 		{@code null}), or if the mandatory dataset attributes are present
	 * 		but invalid.
	 */
	default boolean datasetExists(N5DirectoryPath path) throws N5IOException, N5JsonParseException {

		return getDatasetAttributes(path) != null;
	}

	/**
	 * Test whether a group exists at a given path.
	 * <p>
	 * This tests whether the dialect's group marker is present. What the
	 * group marker is, is defined by the dialect. (For example, in N5
	 * every directory is a group, while Zarr requires a group metadata
	 * file, <em>.zgroup</em> or <em>zarr.json</em>.)
	 * <p>
	 * Returns {@code false} if {@code path} does not exist, is a regular file,
	 * or has no group marker.
	 * <p>
	 * A corrupt group is not reported as a missing one: if the group marker is
	 * present but cannot be parsed, or is not a valid group marker, this
	 * throws {@code N5JsonParseException} rather than returning {@code false}.
	 * This only concerns the group marker. Attributes that are stored
	 * separately from it (for example, N5's <em>attributes.json</em>) are not
	 * validated here.
	 *
	 * @param path
	 * 		path to check
	 *
	 * @return {@code true} if {@code path} is a group
	 *
	 * @throws N5IOException
	 * 		if the existence of the group marker cannot be determined, or the
	 * 		group marker cannot be read
	 * @throws N5JsonParseException
	 * 		if the group marker is present but cannot be parsed, or is not a
	 * 		valid group marker
	 */
	boolean groupExists(N5DirectoryPath path) throws N5IOException, N5JsonParseException;

	/**
	 * List all groups and datasets in a group.
	 * <p>
	 * Implementations are typically not strict on correctness: They may not
	 * check whether the requested {@code path} is actually a group. They may
	 * list all "directory-like" children of {@code path}, and not verify that
	 * they are groups.
	 * <p>
	 * The returned child paths are normal paths (no leading or trailing slashes)
	 * relative to the given {@code path}. To obtain the path of a child
	 * relative to the container root, {@link N5DirectoryPath#resolve path.resolve}
	 * the child path.
	 *
	 * @param path
	 * 		path to list
	 *
	 * @return list of children
	 *
	 * @throws N5NoSuchKeyException
	 * 		if {@code path} does not exist or is not directory-like (e.g., a regular file)
	 * @throws N5IOException
	 * 		if an error occurs during listing
	 */
	String[] list(N5DirectoryPath path) throws N5IOException, N5NoSuchKeyException;

	/**
	 * List all (top-level) attributes and their inferred class of the group or
	 * dataset at the given {@code path}.
	 * <p>
	 * Attribute class is inferred from each attribute's json value (see
	 * {@link GsonUtils#listAttributes(com.google.gson.JsonElement)}).
	 * <p>
	 * Unlike {@code getAttributes}, this does not distinguish a path that is
	 * not a group or dataset from a group or dataset without attributes: both
	 * return an empty map. Use {@link #groupExists} or {@link #datasetExists}
	 * to tell them apart.
	 *
	 * @param path
	 * 		dataset or group path
	 *
	 * @return a map of attribute names to their inferred class
	 *
	 * @throws N5IOException
	 * 		if the attributes cannot be read
	 * @throws N5JsonParseException
	 * 		if the stored attributes are empty, or cannot be parsed as json,
	 * 		or are json but not an object (an array, a primitive, or
	 * 		{@code null}).
	 */
	default Map<String, Class<?>> listAttributes(N5DirectoryPath path) throws N5IOException, N5JsonParseException {

		return GsonUtils.listAttributes(getAttributes(path));
	}

	/**
	 * Reads all attributes of the group or dataset at {@code path}, as one
	 * {@code JsonObject} that maps attribute names to their values.
	 * <p>
	 * Which attributes are included, and where they are stored, is defined by
	 * the dialect. (For example, N5 stores them in <em>attributes.json</em>,
	 * Zarr v3 in the {@code "attributes"} member of <em>zarr.json</em>, and a
	 * Zarr v2 dialect may merge <em>.zattrs</em> with <em>.zarray</em> or
	 * <em>.zgroup</em>.)
	 * <p>
	 * Returns {@code null} if {@code path} is not a group or dataset of this
	 * dialect (e.g., it does not exist, or is a regular file), that is, if
	 * neither {@link #groupExists} nor {@link #datasetExists}. A group or
	 * dataset without attributes returns an empty {@code JsonObject}.
	 * <p>
	 * The returned {@code JsonObject} is not shared with any cache, and is
	 * safe to modify.
	 *
	 * @param path
	 * 		dataset or group path
	 *
	 * @return the attributes, or {@code null} if {@code path} is not a group
	 * 		or dataset
	 *
	 * @throws N5IOException
	 * 		if the attributes cannot be read
	 * @throws N5JsonParseException
	 * 		if the stored attributes are empty, or cannot be parsed as json,
	 * 		or are json but not an object (an array, a primitive, or {@code null}).
	 */
	JsonObject getAttributes(N5DirectoryPath path) throws N5IOException, N5JsonParseException;

	// ┌───────────────────────────────────────────────────────────────────────┐
	// │ WRITE:                                                                │
	// └───────────────────────────────────────────────────────────────────────┘

	/**
	 * Sets the attribute at {@code attributePath} of the group or dataset at
	 * {@code path}. Equivalent to {@link #setAttributes} with a single-entry
	 * map (see there for which attributes an attribute path addresses), except
	 * that a dialect may map some attribute paths to other values, as
	 * {@link #getAttribute} does (e.g., Zarr v2 can map the N5 dataset
	 * attribute keys, like "dimensions", to the corresponding .zarray
	 * values).
	 *
	 * @param path
	 * 		group or dataset path
	 * @param attributePath
	 * 		the attribute path
	 * @param attribute
	 * 		the attribute value
	 * @param <T>
	 * 		the attribute type
	 *
	 * @throws N5IOException
	 * 		if {@code path} is not a group or dataset, or the attributes cannot
	 * 		be read or written
	 * @throws N5JsonParseException
	 * 		if the stored attributes are empty, or cannot be parsed as json,
	 * 		or are json but not an object
	 * @throws IllegalArgumentException
	 * 		if this would make the attributes something other than a json
	 * 		object (e.g., {@code attributePath} "/" with a value that does not
	 * 		serialize to a json object, or "[0]")
	 */
	<T> void setAttribute(
			N5DirectoryPath path,
			String attributePath,
			T attribute) throws N5IOException, N5JsonParseException;

	/**
	 * Sets a map of attributes. The passed attributes are inserted into the
	 * existing attribute tree. New attributes, including their parent objects
	 * will be added, existing attributes whose paths are not included will
	 * remain unchanged, those whose paths are included will be overridden.
	 * <p>
	 * Attribute paths address the attributes as returned by
	 * {@link #getAttributes}, and "/" addresses all of them. Which attributes
	 * these are is defined by the dialect. They may include attributes that
	 * make {@code path} a group or dataset (e.g., in N5 the mandatory dataset
	 * attributes), so changing them may change what {@code path} is or make it
	 * unreadable!
	 * <p>
	 * Attribute path "/" replaces all attributes. Its value must serialize
	 * to a json object, e.g., a {@code JsonObject}, a {@code Map}, or a
	 * plain Java object with fields.
	 * <p>
	 * Entries are applied in the map's iteration order, so for overlapping
	 * paths (e.g., "a" and "a/b") the result depends on that order.
	 * <p>
	 * A {@code null} or empty map changes nothing (but {@code path} must
	 * still be a group or dataset).
	 *
	 * @param path
	 * 		group or dataset path
	 * @param attributes
	 * 		the attribute map of attribute paths and values
	 *
	 * @throws N5IOException
	 * 		if {@code path} is not a group or dataset, or the attributes cannot
	 * 		be read or written
	 * @throws N5JsonParseException
	 * 		if the stored attributes are empty, or cannot be parsed as json,
	 * 		or are json but not an object (they are not overwritten)
	 * @throws IllegalArgumentException
	 * 		if this would make the attributes something other than a json
	 * 		object (e.g., attribute path "/" with a value that does not
	 * 		serialize to a json object, or "[0]"). Nothing is written.
	 */
	void setAttributes(
			N5DirectoryPath path,
			Map<String, ?> attributes) throws N5IOException, N5JsonParseException;

	/**
	 * Removes the attribute at {@code attributePath} from the group or
	 * dataset at {@code path}.
	 * <p>
	 * Attribute paths address the attributes as returned by
	 * {@link #getAttributes} (see {@link #setAttributes}). Attribute path "/"
	 * removes all attributes.
	 * <p>
	 * If {@code path} is not a group or dataset, or has no attributes,
	 * nothing is removed and nothing is written.
	 *
	 * @param path
	 * 		group or dataset path
	 * @param attributePath
	 * 		the attribute path
	 *
	 * @return {@code true} if an attribute was removed
	 *
	 * @throws N5IOException
	 * 		if the attributes cannot be read or written
	 * @throws N5JsonParseException
	 * 		if the stored attributes are empty, or cannot be parsed as json,
	 * 		or are json but not an object (they are not overwritten, also not
	 * 		for attribute path "/")
	 */
	boolean removeAttribute(
			N5DirectoryPath path,
			String attributePath) throws N5IOException, N5JsonParseException;

	/**
	 * Removes the attribute at {@code attributePath} from the group or
	 * dataset at {@code path}, if it is of type {@code T}, and returns it.
	 * <p>
	 * If an attribute exists at {@code attributePath}, but cannot be read as
	 * {@code T}, it is not removed, and {@link N5ClassCastException} is
	 * thrown.
	 * <p>
	 * A json {@code null} is a valid value of any type {@code T}: it is
	 * removed, and returned as {@code JsonNull.INSTANCE} if {@code clazz} is
	 * {@code JsonElement.class} or {@code JsonNull.class} (as
	 * {@link #getAttribute} returns it), and as {@code null} otherwise. So a
	 * {@code null} return value does not tell whether a json {@code null} was
	 * removed or nothing was removed. (Use
	 * {@link #removeAttribute(N5DirectoryPath, String)} if that matters.)
	 * <p>
	 * Attribute paths address the attributes as returned by
	 * {@link #getAttributes} (see {@link #setAttributes}). Attribute path "/"
	 * removes all attributes, if the attributes as a whole can be read as
	 * {@code T} (e.g., {@code clazz} is {@code JsonObject.class} or
	 * {@code Map.class}), and returns them.
	 * <p>
	 * If {@code path} is not a group or dataset, or has no attributes,
	 * nothing is removed and nothing is written.
	 *
	 * @param path
	 * 		group or dataset path
	 * @param attributePath
	 * 		the attribute path
	 * @param clazz
	 * 		the attribute type
	 * @param <T>
	 * 		the attribute type
	 *
	 * @return the removed attribute, or {@code null} if nothing was removed
	 * 		(or a json {@code null} was removed, and {@code clazz} is not
	 * 		{@code JsonElement.class} or {@code JsonNull.class})
	 *
	 * @throws N5IOException
	 * 		if the attributes cannot be read or written
	 * @throws N5JsonParseException
	 * 		if the stored attributes are empty, or cannot be parsed as json,
	 * 		or are json but not an object (they are not overwritten, also not
	 * 		for attribute path "/")
	 * @throws N5ClassCastException
	 * 		if the attribute exists but cannot be read as {@code T} (it is not
	 * 		removed)
	 */
	<T> T removeAttribute(
			N5DirectoryPath path,
			String attributePath,
			Class<T> clazz) throws N5IOException, N5JsonParseException, N5ClassCastException;

	/**
	 * Replaces the mandatory dataset attributes of the existing dataset at
	 * {@code path}. (Use {@link #createDataset} to create a dataset.)
	 * <p>
	 * This exists for modifying or normalizing the dataset attributes of an
	 * existing dataset, for example, to change its dimensions. Take care not to
	 * lose information: The stored dataset attributes are replaced by {@code
	 * attributes} as a whole.
	 * <p>
	 * {@code attributes} must be of the {@code DatasetAttributes} subclass of
	 * this dialect (as returned by {@link #getDatasetAttributes}), which holds
	 * the format-specific information (e.g., the fill value, chunk key
	 * encoding, or dimension names of a Zarr array). (The {@link N5Writer}
	 * methods convert their arguments with {@link
	 * N5Reader#getConvertedDatasetAttributes}.) So modify the attributes as
	 * returned by {@link #getDatasetAttributes}, instead of constructing new
	 * ones. For example, to change the dimensions:
	 * <pre>{@code
	 * dialect.setDatasetAttributes(path, dialect.getDatasetAttributes(path).withDimensions(newDimensions));
	 * }</pre>
	 * <p>
	 * Other attributes of {@code path} are not changed. Existing chunks are
	 * not changed either, so changing, e.g., the data type or block size of a
	 * dataset that has chunks may make them unreadable.
	 *
	 * @param path
	 * 		dataset path
	 * @param attributes
	 * 		the dataset attributes, of this dialect's {@code DatasetAttributes}
	 * 		subclass
	 *
	 * @throws N5IOException
	 * 		if {@code path} is not a dataset (nothing is written), or the
	 * 		attributes cannot be read or written
	 * @throws N5JsonParseException
	 * 		if the stored attributes are empty, or cannot be parsed as json,
	 * 		or are json but not an object, or the stored dataset attributes are
	 * 		invalid (see {@link #datasetExists}). Nothing is written.
	 * @throws IllegalArgumentException
	 * 		if {@code attributes} are not of this dialect's {@code
	 * 		DatasetAttributes} subclass. Nothing is written.
	 */
	void setDatasetAttributes(
			N5DirectoryPath path,
			DatasetAttributes attributes) throws N5IOException, N5JsonParseException, IllegalArgumentException;

	/**
	 * Creates a group at the given {@code path}.
	 * <p>
	 * If {@code path} is already a group, nothing happens. In particular, its
	 * attributes are not changed. If {@code path} or one of its parents is a
	 * dataset, what happens is defined by the dialect. (For example, in N5
	 * every dataset is also a group, so nothing happens, while in Zarr a
	 * dataset cannot be a group, or have children, so this throws.)
	 * <p>
	 * Recursively creates (non-existing) parent groups.
	 *
	 * @param path
	 * 		group path
	 *
	 * @throws N5IOException
	 * 		if {@code path} or one of its parents is a regular file,
	 * 		or the group cannot be created
	 * @throws N5JsonParseException
	 * 		if the dialect has to read the stored metadata of {@code path} or
	 * 		one of its parents (e.g., to check for a dataset), and it cannot be
	 * 		parsed
	 */
	void createGroup(N5DirectoryPath path) throws N5IOException, N5JsonParseException;

	/**
	 * Creates a dataset at {@code path}. This does not create any data, only
	 * the mandatory dataset attributes.
	 * <p>
	 * Recursively creates (non-existing) parent groups.
	 * <p>
	 * If the dataset already exists, its mandatory attributes are replaced.
	 * Other attributes and existing chunks are not changed, so changing, e.g.,
	 * the data type or block size of a dataset that has chunks may make them
	 * unreadable. Whether a group can become a dataset, or a dataset can
	 * contain a dataset, is defined by the dialect. (For example, in N5 every
	 * dataset is also a group, so the group becomes a dataset. In Zarr a
	 * dataset cannot have children, so a group without children becomes a
	 * dataset, and a group with children throws.)
	 * <p>
	 * {@code attributes} must be of the {@code DatasetAttributes} subclass of
	 * this dialect, which holds the format-specific information (e.g., the fill
	 * value, chunk key encoding, or dimension names of a Zarr array). (The
	 * {@link N5Writer} methods that call this convert their arguments with
	 * {@link N5Reader#getConvertedDatasetAttributes}.)
	 *
	 * @param path
	 * 		dataset path
	 * @param attributes
	 * 		the dataset attributes, of this dialect's {@code DatasetAttributes}
	 * 		subclass
	 *
	 * @throws N5IOException
	 * 		if {@code path} or one of its parents is a regular file, or the
	 * 		dataset cannot be created.
	 * @throws N5JsonParseException
	 * 		if the dialect has to read the stored attributes of {@code path} or
	 * 		one of its parents (e.g., to keep other attributes stored in the
	 * 		same file), and they cannot be parsed. Nothing is written.
	 * @throws IllegalArgumentException
	 * 		if {@code attributes} are not of this dialect's {@code
	 * 		DatasetAttributes} subclass. Nothing is written.
	 */
	void createDataset(
			N5DirectoryPath path,
			DatasetAttributes attributes) throws N5IOException, N5JsonParseException, IllegalArgumentException;

	/**
	 * Removes {@code path} and everything stored underneath it: groups,
	 * datasets, their attributes and chunks, and anything else. This does not
	 * depend on the dialect, that is, {@code path} does not need to be a group
	 * or dataset.
	 * <p>
	 * If {@code path} is not directory-like (it does not exist, is a regular
	 * file, or is underneath one), nothing happens. What is directory-like
	 * depends on the storage backend: for example, a directory on a file
	 * system, a key prefix on an object store such as S3, or a group or
	 * dataset in HDF5.
	 * <p>
	 * Removing the root ({@code ""}) removes the container.
	 *
	 * @param path
	 * 		the path to remove
	 *
	 * @return {@code true} if the removal was successful (or there was nothing to remove)
	 *
	 * @throws N5IOException
	 * 		if {@code path} cannot be removed (it may be partially removed)
	 */
	boolean remove(N5DirectoryPath path) throws N5IOException;

}
