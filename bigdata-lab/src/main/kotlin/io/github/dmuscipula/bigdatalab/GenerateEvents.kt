package io.github.dmuscipula.bigdatalab

import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import kotlin.random.Random

private const val DEFAULT_SIZE_MIB = 250L
private const val BYTES_PER_MIB = 1024L * 1024
private const val BAD_ROW_INTERVAL = 1000L
private const val MAX_USER_ID = 100_000
private const val MAX_AMOUNT_CENTS = 100_000
private const val DEFAULT_SEED = 100

private val EVENT_TYPES = listOf("purchase", "refund", "transfer")
private val START_TIME = Instant.parse("2026-11-01T00:00:00Z")

fun main(args: Array<String>) {
    val output = Path.of(args.getOrElse(0) { "events.csv" })
    val sizeMiB = args.getOrNull(1)?.toLong() ?: DEFAULT_SIZE_MIB
    val seed = System.getenv("GENERATOR_SEED")?.toInt() ?: DEFAULT_SEED
    generateEvents(output = output, sizeMiB = sizeMiB, seed = seed)
}

private fun generateEvents(output: Path, sizeMiB: Long, seed: Int) {
    val random = Random(seed)
    val targetBytes = sizeMiB * BYTES_PER_MIB
    var bytesWritten = 0L
    var rowCount = 0L

    Files.newOutputStream(output).buffered().use { stream ->
        while (bytesWritten < targetBytes) {
            rowCount++
            val line = if (rowCount % BAD_ROW_INTERVAL == 0L) {
                "$rowCount,broken\n"
            } else {
                generateEventLine(eventId = rowCount, random = random)
            }
            val bytes = line.toByteArray(Charsets.UTF_8)
            stream.write(bytes)
            bytesWritten += bytes.size
        }
    }

    println("Generated ${Files.size(output)} bytes, $rowCount rows, ${rowCount / BAD_ROW_INTERVAL} malformed")
}

private fun generateEventLine(eventId: Long, random: Random): String {
    val userId = random.nextInt(from = 1, until = MAX_USER_ID + 1)
    val type = EVENT_TYPES.random(random)
    val producedAt = START_TIME.plusSeconds(eventId)
    val amountCents = random.nextInt(MAX_AMOUNT_CENTS + 1)
    val fractionalPart = (amountCents % 100).toString().padStart(length = 2, padChar = '0')
    val amount = "${amountCents / 100}.$fractionalPart"
    return "$eventId,$userId,$type,$producedAt,$amount\n"
}
