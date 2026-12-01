package org.janelia.saalfeldlab.n5;

import com.google.gson.JsonDeserializationContext;
import com.google.gson.JsonDeserializer;
import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.JsonSerializationContext;
import com.google.gson.JsonSerializer;

import java.util.StringJoiner;
import org.janelia.saalfeldlab.n5.codec.BlockCodec;
import org.janelia.saalfeldlab.n5.codec.BlockCodecInfo;
import org.janelia.saalfeldlab.n5.codec.CodecInfo;
import org.janelia.saalfeldlab.n5.codec.N5BlockCodecInfo;
import org.janelia.saalfeldlab.n5.shard.DatasetAccess;
import org.janelia.saalfeldlab.n5.shard.DefaultDatasetAccess;
import org.janelia.saalfeldlab.n5.shard.ShardCodecInfo;
import org.janelia.saalfeldlab.n5.shard.Nesting.NestedGrid;

import java.io.Serializable;
import java.lang.reflect.Type;
import java.util.Arrays;
import java.util.HashMap;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import org.janelia.saalfeldlab.n5.codec.DataCodecInfo;
import org.janelia.saalfeldlab.n5.codec.DatasetCodec;
import org.janelia.saalfeldlab.n5.codec.DatasetCodecInfo;
import org.janelia.saalfeldlab.n5.codec.SourceBlockSize;


/**
 * Mandatory dataset attributes:
 *
 * <ol>
 * <li>long[] : dimensions</li>
 * <li>int[] : blockSize</li>
 * <li>{@link DataType} : dataType</li>
 * <li>{@link CodecInfo}... : encode/decode routines</li>
 * </ol>
 *
 * @author Stephan Saalfeld
 */
public class DatasetAttributes implements Serializable {

	private static final long serialVersionUID = -4521467080388947553L;

	public static final String DIMENSIONS_KEY = "dimensions";
	public static final String BLOCK_SIZE_KEY = "blockSize";
	public static final String SHARD_SIZE_KEY = "shardSize";
	public static final String DATA_TYPE_KEY = "dataType";
	public static final String COMPRESSION_KEY = "compression";
	public static final String CODEC_KEY = "codecs";

	public static final String[] N5_DATASET_ATTRIBUTES = new String[]{
			DIMENSIONS_KEY, BLOCK_SIZE_KEY, DATA_TYPE_KEY, COMPRESSION_KEY, CODEC_KEY
	};

	/* version 0 */
	protected static final String compressionTypeKey = "compressionType";

	private final long[] dimensions;

	// number of samples per chunk per dimension
	private final int[] chunkSize;

	// number of samples per block per dimension
	// identical to chunkSize for non-sharded datasets
	private final int[] blockSize;

	private final DataType dataType;

	private final JsonElement defaultValue;

	private final BlockCodecInfo blockCodecInfo;
	private final DataCodecInfo[] dataCodecInfos;
	private final DatasetCodecInfo[] datasetCodecInfos;

	private transient final DatasetAccess<?> access;

	public DatasetAttributes(
			final long[] dimensions,
			final int[] blockSize,
			final DataType dataType,
			final JsonElement defaultValue,
			final BlockCodecInfo blockCodecInfo,
			final DatasetCodecInfo[] datasetCodecInfos,
			final DataCodecInfo... dataCodecInfos) {

		this.dimensions = dimensions;
		this.dataType = dataType;
		this.blockSize = blockSize;
		this.defaultValue = defaultValue == null ? JsonNull.INSTANCE : defaultValue;

		this.blockCodecInfo = blockCodecInfo == null ? defaultBlockCodecInfo() : blockCodecInfo;
		this.datasetCodecInfos = datasetCodecInfos == null ? new DatasetCodecInfo[0] : datasetCodecInfos;

		if (dataCodecInfos == null)
			this.dataCodecInfos = new DataCodecInfo[0];
		else
			this.dataCodecInfos = Arrays.stream(dataCodecInfos)
					.filter(it -> it != null && !(it instanceof RawCompression))
					.toArray(DataCodecInfo[]::new);

		access = createDatasetAccess();
		chunkSize = access.getGrid().getBlockSize(0);
	}

	public DatasetAttributes(
			final long[] dimensions,
			final int[] outerBlockSize,
			final DataType dataType,
			final BlockCodecInfo blockCodecInfo,
			final DatasetCodecInfo[] datasetCodecInfos,
			final DataCodecInfo... dataCodecInfos) {

		this(dimensions, outerBlockSize, dataType, JsonNull.INSTANCE,
				blockCodecInfo, datasetCodecInfos, dataCodecInfos);
	}

	public DatasetAttributes(
			final long[] dimensions,
			final int[] outerBlockSize,
			final DataType dataType,
			final BlockCodecInfo blockCodecInfo,
			final DataCodecInfo... dataCodecInfos) {

		this(dimensions, outerBlockSize, dataType, blockCodecInfo, null, dataCodecInfos);
	}

	/**
	 * Constructs a DatasetAttributes instance with specified dimensions, block size, data type,
	 * and single compressor with default codec.
	 *
	 * @param dimensions  the dimensions of the dataset
	 * @param blockSize   the size of the blocks in the dataset
	 * @param dataType    the data type of the dataset
	 * @param dataCodecInfos the codecs used encode/decode the data
	 */
	public DatasetAttributes(
			final long[] dimensions,
			final int[] blockSize,
			final DataType dataType,
			final DataCodecInfo... dataCodecInfos) {

		this(dimensions, blockSize, dataType, null, dataCodecInfos);
	}

	/**
	 * Constructs a DatasetAttributes instance with specified dimensions, block size, data type, and default codecs
	 *
	 * @param dimensions the dimensions of the dataset
	 * @param blockSize  the size of the blocks in the dataset
	 * @param dataType   the data type of the dataset
	 */
	public DatasetAttributes(
			final long[] dimensions,
			final int[] blockSize,
			final DataType dataType) {

		this(dimensions, blockSize, dataType, new DataCodecInfo[0]);
	}

	protected DatasetAccess<?> createDatasetAccess() {
		final NestedGrid grid = createGrid(this);
		return new DefaultDatasetAccess<>(grid, createBlockCodecs(this, grid));
	}

	protected static BlockCodec<?>[] createBlockCodecs(DatasetAttributes attrs, NestedGrid grid) {

		final int m = nestingDepth(attrs.getBlockCodecInfo());

		BlockCodecInfo currentBlockCodecInfo = attrs.getBlockCodecInfo();
		DataCodecInfo[] currentDataCodecInfos = attrs.getDataCodecInfos();
		DatasetCodecInfo[] datasetCodecInfos = attrs.getDatasetCodecInfos();
		DataType dataType = attrs.getDataType();

		final BlockCodec<?>[] blockCodecs = new BlockCodec[m];
		for (int l = m - 1; l >= 0; --l) {

			// The innermost block codec writes the blocks output by dataset codecs.
			// These may not be the same data type as reported by the dataset if a codec converts type (e.g. cast_value).
			// Similarly, the dataset codecs may change the shape of blocks.
			final DataType blockCodecDataType;
			final int[] blockCodecBlockSize;
			if (l == 0) {
				blockCodecDataType = encodedDataType(dataType, datasetCodecInfos);
				blockCodecBlockSize = encodedBlockSize(grid.getBlockSize(0), datasetCodecInfos);
				if (m > 1 && blockCodecDataType != dataType)
					throw new N5Exception.N5JsonParseException(
							"Found a type-changing DatasetCodec (" + dataType + " -> " + blockCodecDataType
									+ ") on a sharded dataset. Not handled");
			} else {
				blockCodecDataType = dataType;
				blockCodecBlockSize = grid.getBlockSize(l);
			}

			blockCodecs[l] = currentBlockCodecInfo.create(blockCodecDataType, blockCodecBlockSize, currentDataCodecInfos);
			if (l > 0) {
				final ShardCodecInfo info = (ShardCodecInfo) currentBlockCodecInfo;
				currentBlockCodecInfo = info.getInnerBlockCodecInfo();
				currentDataCodecInfos = info.getInnerDataCodecInfos();
				if (info.getInnerDataCodecInfos() != null) {
					if (datasetCodecInfos != null && datasetCodecInfos.length > 0) {
						throw new N5Exception.N5JsonParseException("Found DatasetCodecs both inside and outside of shards. Not handled");
					}
					else
						datasetCodecInfos = info.getInnerDatasetCodecInfos();
				}
			}
		}

		blockCodecs[0] = blockCodecWithDatasetCodecs(attrs, blockCodecs[0], grid.getBlockSize(0), datasetCodecInfos);
		return blockCodecs;
	}

	protected static NestedGrid createGrid(DatasetAttributes attrs) {
		
		final BlockCodecInfo blockCodecInfo = attrs.getBlockCodecInfo();
		final int m = nestingDepth(blockCodecInfo);

		// There are m codecs: 1 DataBlock codecs, and m-1 shard codecs.
		// The inner-most codec (the DataBlock codec) is at index 0.
		final int[][] blockSizes = new int[m][];

		// NestedGrid validates block sizes, so instantiate it before creating the blockCodecs
		// blockCodecInfo.create below could fail unexpectedly with invalid
		// blockSizes so validate first
		blockSizes[m - 1] = attrs.getBlockSize();
		BlockCodecInfo tmpInfo = blockCodecInfo;
		for (int l = m - 1; l > 0; --l) {
			final ShardCodecInfo info = (ShardCodecInfo)tmpInfo;
			blockSizes[l - 1] = info.getInnerBlockSize();
			tmpInfo = info.getInnerBlockCodecInfo();
		}

		return new NestedGrid(blockSizes, attrs.getDimensions());
	}

	@SuppressWarnings("unchecked")
	protected static BlockCodec<?> blockCodecWithDatasetCodecs(final DatasetAttributes attributes, final BlockCodec<?> blockCodec,
			final int[] chunkSize, final DatasetCodecInfo[] datasetCodecInfos) {

		BlockCodec<?> result = blockCodec;
		if (datasetCodecInfos != null) {

			// The data type stored on disk may differ from the block data type
			// (e.g. due to presence of a CastValueCodec)
			// infer the source data type for each DatasetCodec in the chain

			DataType currentDataType = attributes.getDataType();
			final DataType[] sourceDataTypes = new DataType[datasetCodecInfos.length];

			// Likewise, the shape of the blocks a codec receives may differ from the
			// chunk size (e.g. after a transpose or reshape)
			final SourceBlockSize[] sourceBlockSizes = new SourceBlockSize[datasetCodecInfos.length];
			UnaryOperator<int[]> upstream = UnaryOperator.identity();

			// Each concatenate makes its DatasetCodec run before the one wrapped.
			// So wrapping the DatasetCodecs back to front ensures they are	applied front to back on encode.
			// Similarly for types:
			// sourceDataTypes[i] is the type of the blocks codec i is handed on encode.
			for (int i = 0; i < datasetCodecInfos.length; ++i) {
				sourceDataTypes[i] = currentDataType;
				currentDataType = datasetCodecInfos[i].encodedDataType(currentDataType);

				sourceBlockSizes[i] = SourceBlockSize.of(attributes.getDimensions(), chunkSize, upstream);
				final DatasetCodecInfo info = datasetCodecInfos[i];
				final UnaryOperator<int[]> previous = upstream;
				upstream = size -> info.encodedBlockSize(previous.apply(size));
			}

			for (int i = datasetCodecInfos.length - 1; i >= 0; --i) {
				result = DatasetCodec.concatenate(
						datasetCodecInfos[i].create(attributes, sourceDataTypes[i], sourceBlockSizes[i]), (BlockCodec)result);
			}
		}
		return result;
	}

	/**
	 * The data type the block codec must serialize: the type produced by applying every
	 * dataset codec to blocks of the given type.
	 * <p>
	 * Iteration matches the order {@link #blockCodecWithDatasetCodecs} applies the codecs
	 * in when encoding, which is from the start of the array to the end.
	 *
	 * @param dataType
	 *            the dataset's data type
	 * @param datasetCodecInfos
	 *            the dataset codecs, may be null
	 * @return the data type after the dataset codecs have been applied
	 */
	private static DataType encodedDataType(final DataType dataType, final DatasetCodecInfo[] datasetCodecInfos) {

		DataType result = dataType;
		if (datasetCodecInfos != null)
			for (final DatasetCodecInfo info : datasetCodecInfos)
				result = info.encodedDataType(result);

		return result;
	}

	/**
	 * The size of the blocks the block codec must serialize: the size produced by
	 * applying every dataset codec to a full chunk of the given size.
	 *
	 * @param chunkSize
	 *            the (innermost) chunk size
	 * @param datasetCodecInfos
	 *            the dataset codecs, may be null
	 * @return the block size after the dataset codecs have been applied
	 */
	private static int[] encodedBlockSize(final int[] chunkSize, final DatasetCodecInfo[] datasetCodecInfos) {

		int[] result = chunkSize;
		if (datasetCodecInfos != null)
			for (final DatasetCodecInfo info : datasetCodecInfos)
				result = info.encodedBlockSize(result);

		return result;
	}

	private static int nestingDepth(BlockCodecInfo info) {

		if (info instanceof ShardCodecInfo) {
			return 1 + nestingDepth(((ShardCodecInfo)info).getInnerBlockCodecInfo());
		} else {
			return 1;
		}
	}

	protected BlockCodecInfo defaultBlockCodecInfo() {

		return new N5BlockCodecInfo();
	}

	public long[] getDimensions() {

		return dimensions;
	}

	public int getNumDimensions() {

		return dimensions.length;
	}

	public int[] getChunkSize() {

		return chunkSize;
	}

	public int[] getBlockSize() {

		return blockSize;
	}

	public JsonElement getDefaultValue() {

		return defaultValue;
	}

	public boolean isSharded() {

		return blockCodecInfo instanceof ShardCodecInfo;
	}

	/**
	 * Only used for deserialization for N5 backwards compatibility.
	 * {@link Compression} is no longer a special case. Prefer to reference {@link #getDataCodecInfos()}
	 * Will return {@link RawCompression} if no compression is otherwise provided, for legacy compatibility.
	 * <p>
	 * Deprecated in favor of {@link #getDataCodecInfos()}.
	 *
	 * @return compression CodecInfo, if one was present, or else RawCompression
	 */
	@Deprecated
	public Compression getCompression() {

		return Arrays.stream(dataCodecInfos)
				.filter(it -> it instanceof Compression)
				.map(it -> (Compression)it)
				.findFirst()
				.orElse(new RawCompression());
	}

	public DataType getDataType() {

		return dataType;
	}

	/**
	 * Get the {@link DatasetAccess} for this dataset.
	 *
	 * @return the {@code DatasetAccess} for this dataset
	 */
	protected <T> DatasetAccess<T> getDatasetAccess() {

		return (DatasetAccess<T>) access;
	}

	/**
	 * Returns the {@code NestedGrid} for this dataset, from which block and
	 * shard sizes are accessible.
	 *
	 * @return the NestedGrid
	 */
	public NestedGrid getNestedBlockGrid() {

		return getDatasetAccess().getGrid();
	}

	public BlockCodecInfo getBlockCodecInfo() {

		return blockCodecInfo;
	}

	public DataCodecInfo[] getDataCodecInfos() {

		return dataCodecInfos;
	}

	public DatasetCodecInfo[] getDatasetCodecInfos() {

		return datasetCodecInfos;
	}

	public String relativeBlockPath(long... position) {

		return Arrays.stream(position).mapToObj(Long::toString).collect(Collectors.joining("/"));
	}

	/**
	 * Returns a copy of these {@code DatasetAttributes} with the given
	 * {@code dimensions}. Everything else (block size, data type, fill value,
	 * codecs, sharding, and any format-specific attributes of a subclass) is
	 * kept.
	 * <p>
	 * Use this to change the dimensions of an existing dataset without losing
	 * information, e.g.,
	 * <pre>{@code
	 * n5.setDatasetAttributes(path, n5.getDatasetAttributes(path).withDimensions(newDimensions));
	 * }</pre>
	 * <p>
	 * Subclasses that add attributes must override this method (returning
	 * their own type), otherwise it throws {@code UnsupportedOperationException}.
	 *
	 * @param dimensions
	 * 		the new dimensions (same number of dimensions as before)
	 *
	 * @return a copy of these attributes with the given {@code dimensions}
	 *
	 * @throws IllegalArgumentException
	 * 		if the number of dimensions differs
	 * @throws UnsupportedOperationException
	 * 		if called on a subclass that does not override this method
	 */
	public DatasetAttributes withDimensions(final long[] dimensions) {

		// NB: A subclass that does not override this would silently lose its
		// own attributes in the copy.
		if (getClass() != DatasetAttributes.class)
			throw new UnsupportedOperationException(getClass().getName() + " does not override withDimensions");

		if (dimensions.length != getNumDimensions())
			throw new IllegalArgumentException("Expected " + getNumDimensions() + " dimensions, but got " + dimensions.length);
		return new DatasetAttributes(dimensions.clone(), blockSize, dataType, defaultValue, blockCodecInfo, datasetCodecInfos, dataCodecInfos);
	}

	public HashMap<String, Object> asMap() {

		final HashMap<String, Object> map = new HashMap<>();
		map.put(DIMENSIONS_KEY, dimensions);
		map.put(BLOCK_SIZE_KEY, chunkSize);
		map.put(DATA_TYPE_KEY, dataType);
		map.put(COMPRESSION_KEY, getCompression());
		return map;
	}

	public static Builder builder(final long[] dimensions, final DataType dataType) {

		return new Builder(dimensions, dataType);
	}

	public static Builder builder(final DatasetAttributes attributes) {

		return new Builder(attributes);
	}

	private static final int[] DEFAULT_1D_BLOCK_SIZE = new int[]{65536};
	private static final int[] DEFAULT_2D_BLOCK_SIZE = new int[]{512,512};
	private static final int[] DEFAULT_3D_BLOCK_SIZE = new int[]{128,128,128};
	private static final int DEFAULT_ND_DIM_LEN = 64;

	protected static int[] defaultBlockSize(final long[] dimensions) {

		final int[] blockSize;
		if (dimensions.length == 1)
			blockSize = DEFAULT_1D_BLOCK_SIZE.clone();
		else if (dimensions.length == 2)
			blockSize = DEFAULT_2D_BLOCK_SIZE.clone();
		else if (dimensions.length == 3)
			blockSize = DEFAULT_3D_BLOCK_SIZE.clone();
		else {
			blockSize = new int[dimensions.length];
			Arrays.fill(blockSize, DEFAULT_ND_DIM_LEN);
		}
		for (int i = 0; i < blockSize.length; i++)
			blockSize[i] = (int)Math.min(blockSize[i], dimensions[i]);
		return blockSize;
	}

	public static class Builder {

		private final long[] dimensions;
		private final DataType dataType;

		private int[] blockSize;
		private DataCodecInfo[] dataCodecInfos = new DataCodecInfo[0];

		public Builder(final long[] dimensions, final DataType dataType) {

			this.dimensions = dimensions.clone();
			this.dataType = dataType;
			this.blockSize = defaultBlockSize(dimensions);
		}

		public Builder(final DatasetAttributes attributes) {

			this.dimensions = attributes.getDimensions();
			this.dataType = attributes.getDataType();
			this.blockSize = attributes.getBlockSize();
			this.dataCodecInfos = attributes.getDataCodecInfos();
		}

		public Builder blockSize(final int[] blockSize) {

			this.blockSize = blockSize.clone();
			return this;
		}

		/**
		 * Sets the compression codec. Has no effect if {@code compression} is
		 * null or {@link RawCompression}.
		 *
		 * @param compression the compression to use
		 * @return this builder
		 */
		public Builder compression(final Compression compression) {

			if (compression != null && !(compression instanceof RawCompression))
				this.dataCodecInfos = new DataCodecInfo[]{compression};
			return this;
		}

		public DatasetAttributes build() {
			final int[] resolvedBlockSize = blockSize != null ? blockSize : defaultBlockSize(dimensions);
			return new DatasetAttributes(dimensions, resolvedBlockSize, dataType, new N5BlockCodecInfo(), null, dataCodecInfos);
		}
	}

	private static DatasetAttributesAdapter adapter = null;

	public static DatasetAttributesAdapter getJsonAdapter() {

		if (adapter == null) {
			adapter = new DatasetAttributesAdapter();
		}
		return adapter;
	}

	public static class DatasetAttributesAdapter implements JsonSerializer<DatasetAttributes>, JsonDeserializer<DatasetAttributes> {

		@Override public DatasetAttributes deserialize(JsonElement json, Type typeOfT, JsonDeserializationContext context) throws JsonParseException {

			if (json == null || !json.isJsonObject())
				return null;
			final JsonObject obj = json.getAsJsonObject();
			final boolean validKeySet = obj.has(DIMENSIONS_KEY)
					&& obj.has(BLOCK_SIZE_KEY)
					&& obj.has(DATA_TYPE_KEY)
					&& (obj.has(CODEC_KEY) || obj.has(COMPRESSION_KEY) || obj.has(compressionTypeKey));

			if (!validKeySet)
				return null;

			final long[] dimensions = context.deserialize(obj.get(DIMENSIONS_KEY), long[].class);
			if (dimensions == null)
				throw new JsonParseException("Invalid " + DIMENSIONS_KEY + ": " + obj.get(DIMENSIONS_KEY));
			final int[] blockSize = context.deserialize(obj.get(BLOCK_SIZE_KEY), int[].class);

			final DataType dataType = context.deserialize(obj.get(DATA_TYPE_KEY), DataType.class);

			final BlockCodecInfo blockCodecInfo;
			final DataCodecInfo[] dataCodecs;
			if (obj.has(CODEC_KEY)) {
				final CodecInfo[] codecs = context.deserialize(obj.get(CODEC_KEY), CodecInfo[].class);
				blockCodecInfo = (BlockCodecInfo)codecs[0];
				dataCodecs = new DataCodecInfo[codecs.length - 1];
				for (int i = 1; i < codecs.length; i++) {
					dataCodecs[i - 1] = (DataCodecInfo)codecs[i];
				}
			} else if (obj.has(COMPRESSION_KEY)) {
				final Compression compression = CompressionAdapter.getJsonAdapter().deserialize(obj.get(COMPRESSION_KEY), Compression.class, context);
				if (compression == null)
					throw new JsonParseException("Invalid " + COMPRESSION_KEY + ": " + obj.get(COMPRESSION_KEY));
				dataCodecs = new DataCodecInfo[]{compression};
				blockCodecInfo = new N5BlockCodecInfo();
			} else if (obj.has(compressionTypeKey)) {
				final Compression compression = getCompressionVersion0(obj.get(compressionTypeKey).getAsString());
				if (compression == null)
					throw new JsonParseException("Unknown " + compressionTypeKey + ": " + obj.get(compressionTypeKey));
				dataCodecs = new DataCodecInfo[]{compression};
				blockCodecInfo = new N5BlockCodecInfo();
			} else {
				return null;
			}

			return new DatasetAttributes(dimensions, blockSize, dataType, blockCodecInfo, dataCodecs);
		}

		//FIXME
		// this implements multi-codec serialization for N5. We probably don't want this now
		@Override public JsonElement serialize(DatasetAttributes src, Type typeOfSrc, JsonSerializationContext context) {

			final JsonObject obj = new JsonObject();
			obj.add(DIMENSIONS_KEY, context.serialize(src.dimensions));
			obj.add(BLOCK_SIZE_KEY, context.serialize(src.chunkSize));
			obj.add(DATA_TYPE_KEY, context.serialize(src.dataType));

			final DataCodecInfo[] codecs = src.dataCodecInfos;
			// length > 1 is actually invalid, but this is checked on construction
			if (codecs.length == 0)
				obj.add(COMPRESSION_KEY, context.serialize(new RawCompression()));
			else
				obj.add(COMPRESSION_KEY, context.serialize(codecs[0]));

			return obj;
		}

		private static Compression getCompressionVersion0(final String compressionVersion0Name) {

			switch (compressionVersion0Name) {
			case "raw":
				return new RawCompression();
			case "gzip":
				return new GzipCompression();
			case "bzip2":
				return new Bzip2Compression();
			case "lz4":
				return new Lz4Compression();
			case "xz":
				return new XzCompression();
			}
			return null;
		}
	}

	@Override
	public String toString() {
		return new StringJoiner(", ", DatasetAttributes.class.getSimpleName() + "[", "]")
				.add("blockCodecInfo=" + blockCodecInfo)
				.add("dimensions=" + Arrays.toString(dimensions))
				.add("chunkSize=" + Arrays.toString(chunkSize))
				.add("blockSize=" + Arrays.toString(blockSize))
				.add("dataType=" + dataType)
				.add("defaultValue=" + defaultValue)
				.add("dataCodecInfos=" + Arrays.toString(dataCodecInfos))
				.add("datasetCodecInfos=" + Arrays.toString(datasetCodecInfos))
				.add("access=" + access)
				.toString();
	}
}
