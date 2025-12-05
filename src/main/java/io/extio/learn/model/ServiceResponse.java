package io.extio.learn.model;

/**
 * @author rpamu 03-12-2025
 */
public class ServiceResponse {

    public enum Status {
        SUCCESS(200),
        NOT_FOUND(404),
        INACTIVE(403),
        BAD_REQUEST(400),
        INSUFFICIENT_FUNDS(422),
        DUPLICATE(409),
        INTERNAL_ERROR(500);

        public final int httpCode;
        Status(int httpCode) { this.httpCode = httpCode; }
    }

    public final Status status;
    public final String payload;

    public ServiceResponse(Status status, String payload) {
        this.status = status;
        this.payload = payload;
    }

    public boolean isSuccess() {
        return this.status == Status.SUCCESS;
    }
}