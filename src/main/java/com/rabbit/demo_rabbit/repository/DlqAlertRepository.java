package com.rabbit.demo_rabbit.repository;

import com.rabbit.demo_rabbit.entity.DlqAlert;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;

public interface DlqAlertRepository extends JpaRepository<DlqAlert, Long> {
    List<DlqAlert> findAllByOrderByIdDesc();

    List<DlqAlert> findByAcknowledgedFalseOrderByIdDesc();

    List<DlqAlert> findByDlqNameOrderByIdDesc(String dlqName);

    List<DlqAlert> findByDlqNameAndAcknowledgedFalseOrderByIdDesc(String dlqName);
}
