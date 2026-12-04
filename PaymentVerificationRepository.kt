package com.jikantelah.businesscenter.data.repository

import com.google.firebase.auth.FirebaseAuth
import com.jikantelah.businesscenter.BuildConfig
import com.jikantelah.businesscenter.data.model.PaymentGateway
import com.jikantelah.businesscenter.data.model.PaymentTransaction
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.tasks.await
import kotlinx.coroutines.withContext
import org.json.JSONObject
import java.io.OutputStreamWriter
import java.net.HttpURLConnection
import java.net.URL

data class PaymentVerificationRequest(
    val gateway: PaymentGateway,
    val reference: String,
    val memberUid: String,
    val serviceId: String,
    val quantity: Int,
    val expectedAmountNaira: Double
)

sealed class PaymentVerificationResult {
    data class Verified(
        val transactionId: String,
        val receiptNo: String,
        val verifiedAmountNaira: Double
    ) : PaymentVerificationResult()

    data class Rejected(val reason: String) : PaymentVerificationResult()
}

/**
 * Enforces server-side verification for all bank, Paystack, Flutterwave,
 * Interswitch, and POS payments. The Android client never self-confirms a payment.
 */
class PaymentVerificationRepository(
    private val auth: FirebaseAuth = FirebaseAuth.getInstance()
) {
    suspend fun verifyPaymentOnServer(
        request: PaymentVerificationRequest
    ): PaymentVerificationResult = withContext(Dispatchers.IO) {
        val verifyUrl = BuildConfig.PAYMENT_VERIFY_URL.trim()
        if (verifyUrl.isEmpty()) {
            return@withContext PaymentVerificationResult.Rejected(
                "Ba a saita adireshin tantancewar biyan kuɗi na uwar garke ba (PAYMENT_VERIFY_URL). " +
                    "Ba za a amince da biyan kuɗi ba tare da tantancewar uwar garke ba."
            )
        }

        val parsedUrl = runCatching { URL(verifyUrl) }.getOrNull()
        if (parsedUrl == null || !parsedUrl.protocol.equals("https", ignoreCase = true)) {
            return@withContext PaymentVerificationResult.Rejected(
                "Adireshin tantancewar biyan kuɗi dole ne ya yi amfani da HTTPS mai tsaro."
            )
        }

        val currentUser = auth.currentUser
            ?: return@withContext PaymentVerificationResult.Rejected(
                "Ana buƙatar shiga asusu kafin tantance biyan kuɗi."
            )

        if (request.reference.isBlank()) {
            return@withContext PaymentVerificationResult.Rejected(
                "Ana buƙatar lambar shaida (reference) don tantance biyan kuɗi."
            )
        }

        return@withContext try {
            val idToken = currentUser.getIdToken(false).await().token
                ?: return@withContext PaymentVerificationResult.Rejected(
                    "An kasa samun shaidar tsaro (ID Token)."
                )

            val connection = (parsedUrl.openConnection() as HttpURLConnection).apply {
                requestMethod = "POST"
                connectTimeout = 15_000
                readTimeout = 15_000
                doOutput = true
                setRequestProperty("Content-Type", "application/json")
                setRequestProperty("Authorization", "Bearer $idToken")
            }

            val body = JSONObject().apply {
                put("gateway", request.gateway.label)
                put("reference", request.reference.trim())
                put("memberUid", request.memberUid)
                put("serviceId", request.serviceId)
                put("quantity", request.quantity)
                put("expectedAmount", request.expectedAmountNaira)
            }

            OutputStreamWriter(connection.outputStream, Charsets.UTF_8).use { writer ->
                writer.write(body.toString())
                writer.flush()
            }

            val statusCode = connection.responseCode
            val stream = if (statusCode in 200..299) {
                connection.inputStream
            } else {
                connection.errorStream
            }
            val rawResponse = stream?.bufferedReader()?.use { it.readText() }.orEmpty()
            connection.disconnect()

            if (statusCode !in 200..299) {
                return@withContext PaymentVerificationResult.Rejected(
                    "Tantancewar biyan kuɗi ta gaza (HTTP $statusCode)."
                )
            }

            val json = JSONObject(rawResponse)
            val verified = json.optBoolean("verified", false)
            if (!verified) {
                val msg = json.optString("message", "Uwar garke ba ta tabbatar da wannan biyan kuɗin ba.")
                return@withContext PaymentVerificationResult.Rejected(msg)
            }

            PaymentVerificationResult.Verified(
                transactionId = json.optString("transactionId", request.reference),
                receiptNo = json.optString("receiptNo", ""),
                verifiedAmountNaira = json.optDouble("amount", request.expectedAmountNaira)
            )
        } catch (e: Exception) {
            PaymentVerificationResult.Rejected(
                e.localizedMessage ?: "An sami matsalar haɗi yayin tantance biyan kuɗi."
            )
        }
    }
}
