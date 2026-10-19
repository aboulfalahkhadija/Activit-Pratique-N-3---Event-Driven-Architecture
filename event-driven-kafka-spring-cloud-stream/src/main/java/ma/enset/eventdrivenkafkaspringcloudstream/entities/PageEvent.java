package ma.enset.eventdrivenkafkaspringcloudstream.entities;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.ToString;

import java.util.Date;

@Data
@NoArgsConstructor
@AllArgsConstructor
@ToString
@Builder
public class PageEvent {
    private String name;
    private String user;
    private Date date;
    private long duration;
}
