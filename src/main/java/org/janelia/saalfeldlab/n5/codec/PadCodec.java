package org.janelia.saalfeldlab.n5.codec;

import java.nio.ByteBuffer;
import java.util.Arrays;

import org.janelia.saalfeldlab.n5.DataBlock;
import org.janelia.saalfeldlab.n5.DataType;
import org.janelia.saalfeldlab.n5.N5Exception;
import org.janelia.saalfeldlab.n5.util.SubArrayCopy;

/**
 * Pads blocks that are cropped to the full chunk size.
 * <p>
 * Cropped blocks are padded with the fill value. Blocks are zero-min, so
 * padding affects values away from the origin.
 * <p>
 * Formats that store every chunk at the full chunk shape (e.g. Zarr) need the
 * padding to happen before any other dataset codec, so that those codecs (e.g.
 * reshape) see the chunk shape they were configured for.
 * <p>
 * Decoding returns the block unchanged: the full chunk is what is stored, and
 * readers crop to the dataset border themselves.
 *
 * @param <T>
 *            the type of the blocks' primitive array
 * @see PadCodecInfo
 */
public class PadCodec<T> implements DatasetCodec<T, T> {

	private final int[] chunkSize;

	private final DataType dataType;

	// boxed element of dataType's arrays, or null for OBJECT (no padding)
	private final Object fillValue;

	/**
	 * @param chunkSize
	 *            the size of the full chunk
	 * @param dataType
	 *            the data type of the blocks
	 * @param fillBytes
	 *            the bytes of one element of the fill value, or {@code null}
	 *            for zero ({@code ""} for {@link DataType#STRING}). Missing
	 *            trailing bytes are zero.
	 * @param byteOrder
	 *            the byte order of {@code fillBytes}
	 */
	public PadCodec(final int[] chunkSize, final DataType dataType, final byte[] fillBytes) {

		this.chunkSize = chunkSize.clone();
		this.dataType = dataType;
		this.fillValue = value(dataType, fillBytes );
	}

	/**
	 * @param chunkSize
	 *            the size of the full chunk
	 * @param dataType
	 *            the data type of the blocks
	 * @param fillValue
	 *            the fill value, or {@code null} for zero ({@code ""} for
	 *            {@link DataType#STRING}). For numeric types, any
	 *            {@link Number}; it is converted to the element type of
	 *            {@code dataType}'s arrays, so e.g. {@code 255} for
	 *            {@link DataType#UINT8} becomes {@code (byte)0xff}. For
	 *            {@link DataType#STRING}, a {@link String}. Ignored for
	 *            {@link DataType#OBJECT}, which is not padded.
	 * @throws N5Exception
	 *             if {@code fillValue} does not fit {@code dataType}
	 */
	public PadCodec(final int[] chunkSize, final DataType dataType, final Object fillValue) {

		this.chunkSize = chunkSize.clone();
		this.dataType = dataType;
		this.fillValue = boxedValue(dataType, fillValue);
	}

	public int[] getChunkSize() {

		return chunkSize.clone();
	}

	/**
	 * @return the fill value boxed as the element type of the blocks' arrays,
	 *         or {@code null} for {@link DataType#OBJECT}, which is not padded
	 */
	public Object getFillValue() {

		return fillValue;
	}

	@Override
	@SuppressWarnings("unchecked")
	public DataBlock<T> encode(final DataBlock<T> block) {

		final int[] size = block.getSize();
		if (fillValue == null || Arrays.equals(size, chunkSize))
			return block;

		if (size.length != chunkSize.length)
			throw new N5Exception("Can not pad block at " + Arrays.toString(block.getGridPosition())
					+ " of size " + Arrays.toString(size) + " to chunk size " + Arrays.toString(chunkSize)
					+ ": dimensionality differs");

		for (int d = 0; d < size.length; ++d)
			if (size[d] > chunkSize[d])
				throw new N5Exception("Can not pad block at " + Arrays.toString(block.getGridPosition())
						+ " of size " + Arrays.toString(size) + " to chunk size " + Arrays.toString(chunkSize)
						+ ": it is larger than the chunk");

		final DataBlock<T> padded = (DataBlock<T>)dataType.createDataBlock(chunkSize, block.getGridPosition());
		fill(padded.getData());
		final int[] origin = new int[size.length];
		SubArrayCopy.copy(block.getData(), size, origin, padded.getData(), chunkSize, origin, size);
		return padded;
	}

	@Override
	public DataBlock<T> decode(final DataBlock<T> dataBlock) {

		return dataBlock;
	}

	private void fill(final Object array) {

		switch (dataType) {
		case UINT8:
		case INT8:
			Arrays.fill((byte[])array, (Byte)fillValue);
			break;
		case UINT16:
		case INT16:
			Arrays.fill((short[])array, (Short)fillValue);
			break;
		case UINT32:
		case INT32:
			Arrays.fill((int[])array, (Integer)fillValue);
			break;
		case UINT64:
		case INT64:
			Arrays.fill((long[])array, (Long)fillValue);
			break;
		case FLOAT32:
			Arrays.fill((float[])array, (Float)fillValue);
			break;
		case FLOAT64:
			Arrays.fill((double[])array, (Double)fillValue);
			break;
		case STRING:
			Arrays.fill((String[])array, (String)fillValue);
			break;
		default:
			throw new N5Exception("Can not pad blocks of type " + dataType);
		}
	}

	/**
	 * Converts {@code value} to the boxed element type of {@code dataType}'s
	 * arrays.
	 *
	 * @param value
	 *            the fill value, or {@code null} for zero ({@code ""} for
	 *            {@link DataType#STRING})
	 * @return the fill value boxed as the element type of {@code dataType}'s
	 *         arrays, or {@code null} for {@link DataType#OBJECT}, meaning
	 *         blocks are not padded (see {@link #encode})
	 */
	private static Object boxedValue(final DataType dataType, final Object value) {

		// OBJECT blocks are opaque serialized bytes, not one byte per element,
		// so they can't be padded. null tells encode() to pass them through.
		if (dataType == DataType.OBJECT)
			return null;

		if (dataType == DataType.STRING) {
			if (value == null)
				return "";
			if (value instanceof String)
				return value;
			throw new N5Exception("Fill value " + value + " of type " + value.getClass().getName()
					+ " is not a String, as required for " + dataType);
		}

		if (value != null && !(value instanceof Number))
			throw new N5Exception("Fill value " + value + " of type " + value.getClass().getName()
					+ " is not a Number, as required for " + dataType);

		final Number number = value == null ? 0 : (Number)value;
		switch (dataType) {
		case UINT8:
		case INT8:
			return number.byteValue();
		case UINT16:
		case INT16:
			return number.shortValue();
		case UINT32:
		case INT32:
			return number.intValue();
		case UINT64:
		case INT64:
			return number.longValue();
		case FLOAT32:
			return number.floatValue();
		case FLOAT64:
			return number.doubleValue();
		default:
			throw new N5Exception("Can not pad blocks of type " + dataType);
		}
	}

	/**
	 * Reads one {@code dataType} value from {@code bytes}. This converts,
	 * it does not parse: the format that knows the fill value's syntax provides
	 * the bytes.
	 */
	private static Object value(final DataType dataType, final byte[] bytes) {

		if (dataType == DataType.OBJECT)
			return null;
		if (dataType == DataType.STRING)
			return "";

		final ByteBuffer buffer = ByteBuffer.allocate(Long.BYTES);
		if (bytes != null)
			buffer.put(bytes, 0, Math.min(bytes.length, Long.BYTES));
		buffer.rewind();

		switch (dataType) {
		case UINT8:
		case INT8:
			return buffer.get();
		case UINT16:
		case INT16:
			return buffer.getShort();
		case UINT32:
		case INT32:
			return buffer.getInt();
		case UINT64:
		case INT64:
			return buffer.getLong();
		case FLOAT32:
			return buffer.getFloat();
		case FLOAT64:
			return buffer.getDouble();
		default:
			throw new N5Exception("Can not pad blocks of type " + dataType);
		}
	}
}
