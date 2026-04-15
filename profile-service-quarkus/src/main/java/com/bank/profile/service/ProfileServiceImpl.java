package com.bank.profile.service;
import com.bank.profile.dto.ProfileDto;
import com.bank.profile.entity.Profile;
import com.bank.profile.repository.ProfileRepository;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import org.jboss.logging.Logger;
import java.util.List;
import java.util.stream.Collectors;

@ApplicationScoped
public class ProfileServiceImpl {
    private static final Logger log = Logger.getLogger(ProfileServiceImpl.class);

    @Inject ProfileRepository profileRepository;

    @Transactional
    public ProfileDto create(ProfileDto dto) {
        log.infof("Creating profile for: %s", dto.getEmail());
        Profile profile = new Profile();
        profile.setEmail(dto.getEmail());
        profile.setPhoneNumber(dto.getPhoneNumber());
        profile.setNameOnCard(dto.getNameOnCard());
        profileRepository.persist(profile);
        dto.setId(profile.getId());
        return dto;
    }

    public ProfileDto getById(Long id) {
        Profile p = profileRepository.findByIdOptional(id)
            .orElseThrow(() -> new RuntimeException("Profile not found: " + id));
        ProfileDto dto = new ProfileDto();
        dto.setId(p.getId()); dto.setEmail(p.getEmail());
        dto.setPhoneNumber(p.getPhoneNumber()); dto.setNameOnCard(p.getNameOnCard());
        return dto;
    }

    public List<ProfileDto> getAll() {
        return profileRepository.listAll().stream().map(p -> {
            ProfileDto d = new ProfileDto(); d.setId(p.getId()); d.setEmail(p.getEmail()); return d;
        }).collect(Collectors.toList());
    }

    @Transactional
    public void delete(Long id) {
        profileRepository.findByIdOptional(id).ifPresent(profileRepository::delete);
    }
}
