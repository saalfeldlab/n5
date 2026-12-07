package org.janelia.saalfeldlab.n5.codec;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import org.janelia.saalfeldlab.n5.DataBlock;
import org.janelia.saalfeldlab.n5.DataType;
import org.janelia.saalfeldlab.n5.DatasetAttributes;
import org.janelia.saalfeldlab.n5.IntArrayDataBlock;
import org.janelia.saalfeldlab.n5.N5Exception;
import org.janelia.saalfeldlab.n5.shard.DatasetAccess;
import org.janelia.saalfeldlab.n5.shard.PositionValueAccess;
import org.janelia.saalfeldlab.n5.shard.TestPositionValueAccess;
import org.junit.Test;

import com.google.gson.JsonNull;

public class PadCodecTest {

	private static PadCodecInfo padWith(final int value) {

		return new PadCodecInfo((Object)value);
	}

	/*
	 * fill values
	 */

	@Test
	public void fillValuesAreConvertedToTheDataType() {

		final int[] chunk = {2, 2};
		assertEquals(7, new PadCodec<>(chunk, DataType.INT32, (Object)7).getFillValue());
		assertEquals((short)-2, new PadCodec<>(chunk, DataType.INT16, (Object)(-2)).getFillValue());
		assertEquals((byte)0xff, new PadCodec<>(chunk, DataType.UINT8, (Object)255).getFillValue());
		assertEquals(1.5f, new PadCodec<>(chunk, DataType.FLOAT32, (Object)1.5).getFillValue());
		assertTrue(Double.isNaN((Double)new PadCodec<>(chunk, DataType.FLOAT64, (Object)Double.NaN).getFillValue()));
	}

	@Test
	public void noFillValueIsZero() {

		final int[] chunk = {2, 2};
		assertEquals(0, new PadCodec<>(chunk, DataType.INT32, (Object)null).getFillValue());
		assertEquals(0L, new PadCodec<>(chunk, DataType.UINT64, (Object)null).getFillValue());
		assertEquals(0d, new PadCodec<>(chunk, DataType.FLOAT64, (Object)null).getFillValue());
		assertEquals("", new PadCodec<>(chunk, DataType.STRING, (Object)null).getFillValue());
		assertNull("OBJECT is not padded", new PadCodec<>(chunk, DataType.OBJECT, (Object)7).getFillValue());
	}

	@Test
	public void padCodecInfosWithDifferentFillsDiffer() {

		assertEquals(padWith(7), padWith(7));
		assertEquals(padWith(7).hashCode(), padWith(7).hashCode());
		assertNotEquals(padWith(7), padWith(8));
		assertNotEquals(padWith(7), new PadCodecInfo());
	}

	/*
	 * the codec
	 */

	@Test
	public void croppedBlockIsPaddedAtTheHighEnd() {

		final int[] chunkSize = {4, 5};
		final PadCodec<int[]> codec = new PadCodec<>(chunkSize, DataType.INT32, (Object)7);

		// [2, 3] block, x fastest: values 1..6
		final long[] gridPosition = {3, 1};
		final DataBlock<int[]> padded = codec.encode(new IntArrayDataBlock(new int[]{2, 3}, gridPosition,
				new int[]{1, 2, 3, 4, 5, 6}));

		assertArrayEquals(chunkSize, padded.getSize());
		assertArrayEquals(gridPosition, padded.getGridPosition());
		assertArrayEquals(new int[]{
				1, 2, 7, 7,
				3, 4, 7, 7,
				5, 6, 7, 7,
				7, 7, 7, 7,
				7, 7, 7, 7}, padded.getData());

		assertSame("decode is the identity", padded, codec.decode(padded));
	}

	@Test
	public void fullBlockPassesThrough() {

		final PadCodec<int[]> codec = new PadCodec<>(new int[]{2, 2}, DataType.INT32, (Object)null);
		final DataBlock<int[]> full = new IntArrayDataBlock(new int[]{2, 2}, new long[]{0, 0}, new int[4]);
		assertSame(full, codec.encode(full));
	}

	@Test
	public void oversizedOrWrongRankBlocksAreRejected() {

		final PadCodec<int[]> codec = new PadCodec<>(new int[]{2, 2}, DataType.INT32, (Object)null);
		assertThrows(N5Exception.class,
				() -> codec.encode(new IntArrayDataBlock(new int[]{3, 1}, new long[]{0, 0}, new int[3])));
		assertThrows(N5Exception.class,
				() -> codec.encode(new IntArrayDataBlock(new int[]{2}, new long[]{0}, new int[2])));
	}

	/*
	 * through DatasetAttributes
	 */

	@Test
	public void rawBytesEdgeChunksArePaddedWithTheFillValue() {

		final long[] dimensions = {10, 7};
		final int[] chunkSize = {4, 4};
		final Attributes attributes = new Attributes(dimensions, chunkSize, new RawBlockCodecInfo(), padWith(7));

		final PositionValueAccess store = new TestPositionValueAccess();
		final DatasetAccess<int[]> access = attributes.getDatasetAccess();

		// grid position [2, 1] holds [2, 3]
		final long[] gridPosition = {2, 1};
		access.writeChunk(store, new IntArrayDataBlock(new int[]{2, 3}, gridPosition, new int[]{1, 2, 3, 4, 5, 6}));

		final DataBlock<int[]> read = access.readChunk(store, gridPosition);
		assertArrayEquals(chunkSize, read.getSize());
		assertArrayEquals(new int[]{
				1, 2, 7, 7,
				3, 4, 7, 7,
				5, 6, 7, 7,
				7, 7, 7, 7}, read.getData());
	}

	@Test
	public void withoutPadEdgeChunksAreNotPadded() {

		// the N5 format stores cropped blocks
		final long[] dimensions = {10, 7};
		final int[] chunkSize = {4, 4};
		final Attributes attributes = new Attributes(dimensions, chunkSize, new N5BlockCodecInfo());

		final PositionValueAccess store = new TestPositionValueAccess();
		final DatasetAccess<int[]> access = attributes.getDatasetAccess();
		final long[] gridPosition = {2, 1};
		access.writeChunk(store, new IntArrayDataBlock(new int[]{2, 3}, gridPosition, new int[]{1, 2, 3, 4, 5, 6}));

		final DataBlock<int[]> read = access.readChunk(store, gridPosition);
		assertArrayEquals(new int[]{2, 3}, read.getSize());
		assertArrayEquals(new int[]{1, 2, 3, 4, 5, 6}, read.getData());
	}

	private static class Attributes extends DatasetAttributes {

		Attributes(final long[] dimensions, final int[] blockSize, final BlockCodecInfo blockCodecInfo,
				final DatasetCodecInfo... datasetCodecInfos) {

			super(dimensions, blockSize, DataType.INT32, JsonNull.INSTANCE, blockCodecInfo, datasetCodecInfos);
		}

		@Override // to make this accessible for the test
		protected <T> DatasetAccess<T> getDatasetAccess() {

			return super.getDatasetAccess();
		}
	}
}
