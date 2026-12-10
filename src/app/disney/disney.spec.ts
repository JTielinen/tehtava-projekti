import { ComponentFixture, TestBed } from '@angular/core/testing';
import { Disney } from './disney';

describe('Disney', () => {
  let component: Disney;
  let fixture: ComponentFixture<Disney>;

  beforeEach(async () => {
    await TestBed.configureTestingModule({
      imports: [Disney],
    }).compileComponents();

    fixture = TestBed.createComponent(Disney);
    component = fixture.componentInstance;
    await fixture.whenStable();
  });

  it('should create', () => {
    expect(component).toBeTruthy();
  });
});
