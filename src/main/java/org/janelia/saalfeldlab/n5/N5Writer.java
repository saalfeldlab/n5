package org.janelia.saalfeldlab.n5;


import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import org.janelia.saalfeldlab.n5.shard.Nesting.NestedGrid;

/**
 * A simple structured container API for hierarchies of chunked
 * n-dimensional datasets and attributes.
 *
 * @author Stephan Saalfeld
 * @see "https://github.com/axtimwalde/n5"
 */
public interface N5Writer extends N5Reader {

	/**
	 * Sets an attribute.
	 *
	 * @param groupPath group path
	 * @param attributePath the key
	 * @param attribute the attribute
	 * @param <T> the attribute type
	 * @throws N5Exception the exception
	 */
	<T> void setAttribute(
			String groupPath,
			String attributePath,
			T attribute) throws N5Exception;

	/**
	 * Sets a map of attributes.  The passed attributes are inserted into the
	 * existing attribute tree.  New attributes, including their parent
	 * objects will be added, existing attributes whose paths are not included
	 * will remain unchanged, those whose paths are included will be overridden.
	 *
	 * @param groupPath group path
	 * @param attributes the attribute map of attribute paths and values
	 * @throws N5Exception the exception
	 */
	void setAttributes(
			String groupPath,
			Map<String, ?> attributes) throws N5Exception;

	/**
	 * Remove the attribute at {@code attributePath} from a group or dataset.
	 * <p>
	 * Attribute path "/" removes all attributes. If {@code groupPath} is not
	 * a group or dataset, or has no attributes, nothing is removed.
	 *
	 * @param groupPath group or dataset path
	 * @param attributePath of attribute to remove
	 * @return true if an attribute was removed, else false
	 * @throws N5Exception if the attributes cannot be read, parsed, or written
	 */
	boolean removeAttribute(String groupPath, String attributePath) throws N5Exception;

	/**
	 * Remove the attribute at {@code attributePath} from a group or dataset,
	 * if it is of type {@code T}, and return it.
	 * <p>
	 * If an attribute exists at {@code attributePath}, but cannot be read as
	 * {@code T}, it is not removed (and an exception is thrown). A json
	 * {@code null} is removed, and returned as {@code JsonNull.INSTANCE} if
	 * {@code clazz} is {@code JsonElement.class} or {@code JsonNull.class},
	 * and as {@code null} otherwise. Attribute path "/" removes all
	 * attributes.
	 *
	 * @param groupPath group or dataset path
	 * @param attributePath of attribute to remove
	 * @param clazz of the attribute to remove
	 * @param <T> of the attribute
	 * @return the removed attribute, as {@code T}, or {@code null} if nothing
	 *         was removed (or a json {@code null} was removed, and
	 *         {@code clazz} is not {@code JsonElement.class} or
	 *         {@code JsonNull.class})
	 * @throws N5Exception if the attributes cannot be read, parsed, or
	 *         written, or the attribute cannot be read as {@code T}
	 */
	<T> T removeAttribute(String groupPath, String attributePath, Class<T> clazz) throws N5Exception;

	/**
	 * Remove attributes as provided by {@code attributePaths}.
	 * <p>
	 * If any element of {@code attributePaths} does not exist, it will be ignored.
	 * If at least one attribute from {@code attributePaths} is removed, this will
	 * return {@code true}.
	 *
	 * @param groupPath group or dataset path
	 * @param attributePaths to remove
	 * @return true if any of the listed attributes were removed
	 * @throws N5Exception if the attributes cannot be read, parsed, or written
	 */
	default boolean removeAttributes(final String groupPath, final List<String> attributePaths) throws N5Exception {

		final String normalPath = N5URI.normalizeGroupPath(groupPath);
		boolean removed = false;
		for (final String attribute : attributePaths) {
			removed |= removeAttribute(normalPath, N5URI.normalizeAttributePath(attribute));
		}
		return removed;
	}

	/**
	 * Replaces the mandatory dataset attributes of an existing dataset. (Use
	 * {@link #createDataset(String, DatasetAttributes)} to create a dataset.)
	 * <p>
	 * This exists for modifying or normalizing the dataset attributes of an
	 * existing dataset, for example, to change its dimensions. Take care not to
	 * lose information: The stored dataset attributes are replaced by {@code
	 * datasetAttributes} as a whole. Each format has its own {@code
	 * DatasetAttributes} subclass, which holds format-specific information
	 * (e.g., the fill value, chunk key encoding, or dimension names of a Zarr
	 * array). A plain {@code DatasetAttributes} (or one of another format) is
	 * converted to the format's subclass (see {@link
	 * #getConvertedDatasetAttributes}), with defaults for everything it does
	 * not have, which overwrite the stored values. So modify the attributes
	 * as returned by {@link #getDatasetAttributes(String)} or {@link
	 * #createDataset(String, DatasetAttributes)}, instead of constructing new
	 * ones. For example, to change the dimensions:
	 * <pre>{@code
	 * n5.setDatasetAttributes(path, n5.getDatasetAttributes(path).withDimensions(newDimensions));
	 * }</pre>
	 * <p>
	 * Other (user) attributes are not changed. Existing chunks are not changed
	 * either, so changing, e.g., the data type or block size of a dataset that
	 * has chunks may make them unreadable.
	 *
	 * @param datasetPath dataset path
	 * @param datasetAttributes the dataset attributes
	 * @throws N5Exception if {@code datasetPath} is not a dataset, or the
	 *         attributes cannot be read, parsed, or written
	 */
	void setDatasetAttributes(
			String datasetPath,
			DatasetAttributes datasetAttributes) throws N5Exception;

	/**
	 * Set the SemVer version of this container as specified in the
	 * {@link N5Reader#VERSION_KEY} attribute of the root group. This default
	 * implementation writes the version only if the current version is not
	 * equal {@link N5Reader#VERSION}.
	 *
	 * @throws N5Exception the exception
	 */
	default void setVersion() throws N5Exception {

		if (!VERSION.equals(getVersion()))
			setAttribute("/", VERSION_KEY, VERSION.toString());
	}

	/**
	 * Creates a group. If the group already exists, nothing happens.
	 * <p>
	 * Recursively creates (non-existing) parent groups.
	 *
	 * @param groupPath the path
	 * @throws N5Exception if the group cannot be created, e.g., because
	 *         {@code groupPath} or one of its parents is a regular file
	 */
	void createGroup(String groupPath) throws N5Exception;

	/**
	 * Removes a group or dataset (directory and all contained files).
	 *
	 * <p>
	 * <code>{@link #remove(String) remove("")}</code> or
	 * <code>{@link #remove(String) remove("/")}</code> will delete this N5
	 * container. Please note that no checks for safety will be performed,
	 * e.g. <code>{@link #remove(String) remove("..")}</code> will try to
	 * recursively delete the parent directory of this N5 container which
	 * only fails because it attempts to delete the parent directory before it
	 * is empty.
	 *
	 * @param groupPath group path
	 * @return true if there is no group or dataset at {@code groupPath}
	 *         afterwards (also if there was none before)
	 * @throws N5Exception if {@code groupPath} cannot be removed (it may be
	 *         partially removed)
	 */
	boolean remove(String groupPath) throws N5Exception;

	/**
	 * Removes the N5 container.
	 *
	 * @return true if removal was successful, false otherwise
	 * @throws N5Exception the exception
	 */
	default boolean remove() throws N5Exception {

		return remove("/");
	}

	/**
	 * Creates a dataset. This does not create any data but the path and
	 * mandatory attributes only. The returned DatasetAttributes should be used
	 * for future read/write operations on this dataset. It may not be the same
	 * DatasetAttributes object that was provided, depending on the implementation.
	 * <p>
	 * Recursively creates (non-existing) parent groups.
	 * <p>
	 * If the dataset already exists, its mandatory attributes are replaced.
	 * Other attributes and existing chunks are not changed, so changing, e.g.,
	 * the data type or block size of a dataset that has chunks may make them
	 * unreadable. Whether an existing group can become a dataset depends on the
	 * format: in N5 every dataset is also a group, so the group becomes a
	 * dataset. In Zarr a dataset cannot have children, so a group without
	 * children becomes a dataset, and a group with children throws.
	 *
	 * @param datasetPath dataset path
	 * @param datasetAttributes the dataset attributes
	 * @return DatasetAttributes optimal attributes object to be used for read/write operations
	 * @throws N5Exception if the dataset cannot be created, e.g., because
	 *         {@code datasetPath} or one of its parents is a regular file, or
	 *         the stored attributes cannot be read or parsed
	 */
	DatasetAttributes createDataset(
			String datasetPath,
			DatasetAttributes datasetAttributes) throws N5Exception;

	/**
	 * Creates a dataset. This does not create any data but the path and
	 * mandatory attributes only. Returns the DatasetAttributes object to be
	 * used for future read/write operations on this dataset.
	 *
	 * @param datasetPath dataset path
	 * @param dimensions the dataset dimensions
	 * @param blockSize the block size
	 * @param dataType the data type
	 * @param compression the compression
	 * @return DatasetAttributes optimal attributes object to be used for read/write operations
	 * @throws N5Exception
	 */
	default DatasetAttributes createDataset(
			final String datasetPath,
			final long[] dimensions,
			final int[] blockSize,
			final DataType dataType,
			final Compression compression) throws N5Exception {

		return createDataset(datasetPath, new DatasetAttributes(dimensions, blockSize, dataType, compression));
	}

	/**
	 * Writes a chunk represented by a {@link DataBlock}.
	 *
	 * @param datasetPath dataset path
	 * @param datasetAttributes the dataset attributes
	 * @param chunk the chunk as a DataBlock
	 * @param <T> the data block data type
	 * @throws N5Exception the exception
	 */
	<T> void writeChunk(
			String datasetPath,
			DatasetAttributes datasetAttributes,
			DataBlock<T> chunk) throws N5Exception;

	/**
	 * Write multiple chunks represented by {@link DataBlock}s, useful for aggregation.
	 *
	 * @param datasetPath dataset path
	 * @param datasetAttributes the dataset attributes
	 * @param chunks the chunks
	 * @param <T> the data block data type
	 * @throws N5Exception the exception
	 */
	default <T> void writeChunks(
			final String datasetPath,
			final DatasetAttributes datasetAttributes,
			final DataBlock<T>... chunks) throws N5Exception {

		// default method is naive
		final DatasetAttributes convertedAttributes = getConvertedDatasetAttributes(datasetAttributes);
		for (DataBlock<T> block : chunks) {
			writeChunk(datasetPath, convertedAttributes, block);
		}
	}

	/**
	 * Writes a block stored as a {@link DataBlock}.
	 * <p>
	 * A block is the highest (coarsest) level of the dataset's {@link NestedGrid},
	 * that is, a shard if the dataset is sharded, or a chunk otherwise.
	 * <p>
	 * This method's behavior is identical to {@link #writeChunk} for un-sharded datasets.
	 *
	 * @param pathName dataset path
	 * @param datasetAttributes the dataset attributes
	 * @param dataBlock the data block
	 * @param <T> the data block data type
	 * @throws N5Exception the exception
	 *
	 * @see DatasetAttributes#getNestedBlockGrid()
	 */
	<T> void writeBlock(
			String pathName,
			DatasetAttributes datasetAttributes,
			DataBlock<T> dataBlock) throws N5Exception;

	@FunctionalInterface
	interface DataBlockSupplier<T> {

		/**
		 *
		 * @param gridPos
		 * @param existingDataBlock
		 * 		existing data to be merged into the new data block (may be {@code null})
		 *
		 * @return data block at the given gridPos
		 */
		DataBlock<T> get(long[] gridPos, DataBlock<T> existingDataBlock);
	}

	/**
	 * @param datasetPath the dataset path
	 * @param datasetAttributes the dataset attributes
	 * @param min min pixel coordinate of region to write
	 * @param size size in pixels of region to write
	 * @param chunkSupplier is asked to create chunks within the given region
	 * @param writeFully if false, merge existing data in shards/blocks that overlap the region boundary. if true, override everything.
	 * @throws N5Exception the exception
	 */
	<T> void writeRegion(
			String datasetPath,
			DatasetAttributes datasetAttributes,
			long[] min,
			long[] size,
			DataBlockSupplier<T> chunkSupplier,
			boolean writeFully) throws N5Exception;

	/**
	 * @param datasetPath the dataset path
	 * @param datasetAttributes the dataset attributes
	 * @param min min pixel coordinate of region to write
	 * @param size size in pixels of region to write
	 * @param chunkSupplier is asked to create chunks within the given region
	 * @param writeFully if false, merge existing data in shards/chunks that overlap the region boundary. if true, override everything.
	 * @param exec used to parallelize over blocks (chunks and shards)
	 * @throws N5Exception the exception
	 */
	<T> void writeRegion(
			String datasetPath,
			DatasetAttributes datasetAttributes,
			long[] min,
			long[] size,
			DataBlockSupplier<T> chunkSupplier,
			boolean writeFully,
			ExecutorService exec) throws N5Exception, InterruptedException, ExecutionException;

	/**
	 * Deletes the block at {@code gridPosition}.
	 * <p>
	 * A block is the highest (coarsest) level of the dataset's {@link NestedGrid},
	 * that is, a shard if the dataset is sharded, or a chunk otherwise.
	 * Note that {@code gridPosition} is in units of blocks at the highest
	 * (coarsest) level, too.
	 * <p>
	 * This method's behavior is identical to {@link #deleteChunk} for un-sharded datasets.
	 *
	 * @param datasetPath dataset path
	 * @param gridPosition position of block to be deleted
	 * @throws N5Exception if the block exists but could not be deleted
	 *
	 * @return {@code true} if the block at {@code gridPosition} existed and was deleted.
	 */
	default boolean deleteBlock(
			final String datasetPath,
			final long... gridPosition) throws N5Exception {

		final DatasetAttributes datasetAttributes = getDatasetAttributes(datasetPath);
		return deleteBlock(datasetPath, datasetAttributes, gridPosition);
	}

	/**
	 * Deletes the block at {@code gridPosition}.
	 * <p>
	 * A block is the highest (coarsest) level of the dataset's {@link NestedGrid},
	 * that is, a shard if the dataset is sharded, or a chunk otherwise.
	 * Note that {@code gridPosition} is in units of blocks at the highest
	 * (coarsest) level, too.
	 * <p>
	 * This method's behavior is identical to {@link #deleteChunk} for un-sharded datasets.
	 *
	 * @param datasetPath the dataset path
	 * @param datasetAttributes the dataset attributes
	 * @param gridPosition position of block to be deleted
	 * @throws N5Exception if the block exists but could not be deleted
	 *
	 * @return {@code true} if the block at {@code gridPosition} existed and was deleted.
	 */
	boolean deleteBlock(
			String datasetPath,
			DatasetAttributes datasetAttributes,
			long... gridPosition) throws N5Exception;

	/**
	 * Deletes the chunk at {@code gridPosition}.
	 * <p>
	 * Note that {@code gridPosition} is in units of chunks.
	 *
	 * @param datasetPath dataset path
	 * @param gridPosition position of chunk to be deleted
	 * @throws N5Exception if the chunk exists but could not be deleted
	 *
	 * @return {@code true} if the chunk at {@code gridPosition} existed and was deleted.
	 */
	default boolean deleteChunk(
			final String datasetPath,
			final long... gridPosition) throws N5Exception {
		final DatasetAttributes datasetAttributes = getDatasetAttributes(datasetPath);
		return deleteChunk(datasetPath, datasetAttributes, gridPosition);
	}

	/**
	 * Deletes the chunk at {@code gridPosition}.
	 * <p>
	 * Note that {@code gridPosition} is in units of chunks.
	 *
	 * @param datasetPath the dataset path
	 * @param datasetAttributes the dataset attributes
	 * @param gridPosition position of chunk to be deleted
	 * @throws N5Exception if the chunk exists but could not be deleted
	 *
	 * @return {@code true} if the chunk at {@code gridPosition} existed and was deleted.
	 */
	boolean deleteChunk(
			String datasetPath,
			DatasetAttributes datasetAttributes,
			long... gridPosition) throws N5Exception;

	/**
	 * Deletes the chunks at the given {@code gridPositions}.
	 * <p>
	 * Note that {@code gridPositions} are in units of chunks.
	 *
	 * @param datasetPath dataset path
	 * @param gridPositions a list of grid positions
	 * @return {@code true} if any of the specified chunks existed and was deleted
	 * @throws N5Exception if any of the chunks did exist but could not be deleted
	 */
	default boolean deleteChunks(
			String datasetPath,
			DatasetAttributes datasetAttributes,
			List<long[]> gridPositions) throws N5Exception {

		boolean deleted = false;
		for (long[] pos : gridPositions) {
			deleted |= deleteChunk(datasetPath, datasetAttributes, pos);
		}
		return deleted;
	}

	/**
	 * Save a {@link Serializable} as an N5 {@link DataBlock} at a given offset.
	 * The offset is given in {@link DataBlock} grid coordinates.
	 *
	 * @param object the object to serialize
	 * @param datasetPath the dataset path
	 * @param datasetAttributes the dataset attributes
	 * @param gridPosition the grid position
	 * @throws N5Exception the exception
	 */
	default void writeSerializedBlock(
			final Serializable object,
			final String datasetPath,
			final DatasetAttributes datasetAttributes,
			final long... gridPosition) throws N5Exception {

		final DatasetAttributes convertedDatasetAttributes = getConvertedDatasetAttributes(datasetAttributes);
		final ByteArrayOutputStream byteOutputStream = new ByteArrayOutputStream();
		try (ObjectOutputStream out = new ObjectOutputStream(byteOutputStream)) {
			out.writeObject(object);
		} catch (final IOException | UncheckedIOException e) {
			throw new N5Exception.N5IOException(e);
		}
		final byte[] bytes = byteOutputStream.toByteArray();
		final DataBlock<?> dataBlock = new ByteArrayDataBlock(null, gridPosition, bytes);
		writeChunk(datasetPath, convertedDatasetAttributes, dataBlock);
	}
}
