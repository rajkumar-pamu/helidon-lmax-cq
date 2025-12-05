package io.extio.learn.model;

/**
 * @author rpamu 03-12-2025
 */
public class InboundRequest {
    public RequestIdentifier request_identifier;
    public RequestData request_data;

    public static class RequestIdentifier {
        public String xref;
        public String user_id;
        public String password;
        public String channel;
    }

    public static class RequestData {
        public long source_acc;
        public long dest_acc;
        public long amt;
    }
}